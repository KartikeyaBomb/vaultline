package client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"

	pb "github.com/KartikeyaBomb/vaultline/gen/vaultline/v1"
	"github.com/KartikeyaBomb/vaultline/internal/hash"
	"github.com/KartikeyaBomb/vaultline/internal/tree"
)

// Restore writes the tree whose root node is root into dest. dest must not
// exist or must be an empty directory.
//
// File data is fetched by a pool of workers and written at each chunk's
// offset with pwrite. Every chunk is verified twice: the store checks its
// hash, and Restore checks its length against the tree. Directory modes and
// mtimes are applied last, deepest first, so that a read-only directory
// doesn't block restoring its contents.
func Restore(ctx context.Context, store ChunkStore, root hash.ChunkID, dest string, opts Options) (Stats, error) {
	opts = opts.withDefaults()
	if err := prepareDest(dest); err != nil {
		return Stats{}, fmt.Errorf("restore: %w", err)
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	r := &restore{ctx: ctx, store: store, fetch: newFetcher(ctx, store, opts.GetWorkers)}
	walkErr := r.dir(root, dest)
	if walkErr != nil {
		cancel()
	}
	fetchErr := r.fetch.wait()
	if err := errors.Join(walkErr, fetchErr); err != nil {
		return r.stats, fmt.Errorf("restore: %w", err)
	}
	for _, d := range r.dirs { // post-order: children before parents
		if err := setMeta(d.path, d.mode, d.mtime); err != nil {
			return r.stats, fmt.Errorf("restore: %w", err)
		}
	}
	return r.stats, nil
}

// prepareDest creates dest, or checks that it is an empty directory.
func prepareDest(dest string) error {
	f, err := os.Open(dest)
	if errors.Is(err, os.ErrNotExist) {
		return os.MkdirAll(dest, 0o755)
	}
	if err != nil {
		return err
	}
	defer f.Close()
	if _, err := f.Readdirnames(1); err != io.EOF {
		if err == nil {
			return fmt.Errorf("destination %s is not empty", dest)
		}
		return err
	}
	return nil
}

type restore struct {
	ctx   context.Context
	store ChunkStore
	fetch *fetcher
	stats Stats
	dirs  []dirMeta
}

type dirMeta struct {
	path  string
	mode  uint32
	mtime int64
}

// dir restores the contents of tree node id into the existing directory path.
func (r *restore) dir(id hash.ChunkID, path string) error {
	data, err := r.store.Get(r.ctx, id)
	if err != nil {
		return fmt.Errorf("%s: fetch tree %s: %w", path, id.Short(), err)
	}
	node, err := tree.Decode(data)
	if err != nil {
		return fmt.Errorf("%s: tree %s: %w", path, id.Short(), err)
	}
	for _, e := range node.Entries {
		if err := r.ctx.Err(); err != nil {
			return err
		}
		// Decode guarantees the name is one path component.
		p := filepath.Join(path, string(e.Name))
		switch e.Type {
		case pb.EntryType_ENTRY_TYPE_DIR:
			// 0700 while restoring; the real mode is applied at the end.
			if err := os.Mkdir(p, 0o700); err != nil {
				return err
			}
			if err := r.dir(tree.ChunkID(e.Subtree), p); err != nil {
				return err
			}
			r.dirs = append(r.dirs, dirMeta{p, e.Mode, e.MtimeNs})
			r.stats.Dirs++
		case pb.EntryType_ENTRY_TYPE_FILE:
			if err := r.file(p, e); err != nil {
				return err
			}
			r.stats.Files++
			r.stats.LogicalBytes += int64(e.Size)
		case pb.EntryType_ENTRY_TYPE_SYMLINK:
			if err := os.Symlink(string(e.SymlinkTarget), p); err != nil {
				return err
			}
			t := unix.NsecToTimespec(e.MtimeNs)
			if err := unix.UtimesNanoAt(unix.AT_FDCWD, p, []unix.Timespec{t, t}, unix.AT_SYMLINK_NOFOLLOW); err != nil {
				return fmt.Errorf("%s: set symlink mtime: %w", p, err)
			}
			r.stats.Symlinks++
		}
	}
	return nil
}

// file creates p and queues its chunks. The fetcher closes the file and sets
// its metadata once the last chunk is written.
func (r *restore) file(p string, e *pb.Entry) error {
	// O_EXCL: never write through something already at p, such as a symlink.
	f, err := os.OpenFile(p, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	pf := &pendingFile{f: f, path: p, mode: e.Mode, mtime: e.MtimeNs}
	if len(e.Chunks) == 0 {
		return pf.finish()
	}
	// Size the file up front so chunks can be written in any order.
	if err := f.Truncate(int64(e.Size)); err != nil {
		f.Close()
		return err
	}
	// One extra reference is held while chunks are being queued, so the file
	// can't be finished before the last one is queued.
	pf.remaining.Store(int64(len(e.Chunks)) + 1)
	var off int64
	for i, c := range e.Chunks {
		r.stats.ChunkRefs++
		if err := r.fetch.get(fetch{file: pf, id: tree.ChunkID(c.Id), size: c.Size, off: off}); err != nil {
			// Drop the references of the chunks that were never queued and
			// our own; the queued ones drain and the last one closes f.
			pf.failed.Store(true)
			_ = pf.release(int64(len(e.Chunks)-i) + 1)
			return err
		}
		off += int64(c.Size)
	}
	return pf.release(1)
}

type pendingFile struct {
	f         *os.File
	path      string
	mode      uint32
	mtime     int64
	remaining atomic.Int64
	failed    atomic.Bool
}

// release drops n references and finishes the file when none are left.
func (pf *pendingFile) release(n int64) error {
	if pf.remaining.Add(-n) != 0 {
		return nil
	}
	if pf.failed.Load() {
		return pf.f.Close()
	}
	return pf.finish()
}

func (pf *pendingFile) finish() error {
	if err := pf.f.Close(); err != nil {
		return err
	}
	return setMeta(pf.path, pf.mode, pf.mtime)
}

func setMeta(path string, mode uint32, mtime int64) error {
	if err := os.Chmod(path, fileMode(mode)); err != nil {
		return err
	}
	t := time.Unix(0, mtime)
	return os.Chtimes(path, t, t)
}

// fetcher reads chunks on a pool of workers and writes them into files.
type fetcher struct {
	ctx   context.Context
	store ChunkStore
	jobs  chan fetch
	wg    sync.WaitGroup

	mu  sync.Mutex
	err error
}

type fetch struct {
	file *pendingFile
	id   hash.ChunkID
	size uint32
	off  int64
}

func newFetcher(ctx context.Context, store ChunkStore, workers int) *fetcher {
	f := &fetcher{ctx: ctx, store: store, jobs: make(chan fetch, 4*workers)}
	for range workers {
		f.wg.Add(1)
		go f.work()
	}
	return f
}

// get queues j. If it returns an error, j was not queued.
func (f *fetcher) get(j fetch) error {
	if err := f.firstErr(); err != nil {
		return err
	}
	select {
	case f.jobs <- j:
		return nil
	case <-f.ctx.Done():
		return f.ctx.Err()
	}
}

func (f *fetcher) work() {
	defer f.wg.Done()
	for j := range f.jobs {
		if err := f.do(j); err != nil {
			j.file.failed.Store(true)
			f.fail(err)
		}
		if err := j.file.release(1); err != nil {
			f.fail(fmt.Errorf("%s: %w", j.file.path, err))
		}
	}
}

func (f *fetcher) do(j fetch) error {
	if j.file.failed.Load() || f.firstErr() != nil || f.ctx.Err() != nil {
		return nil // drain; the error is already recorded
	}
	data, err := f.store.Get(f.ctx, j.id)
	if err != nil {
		return fmt.Errorf("%s: chunk %s: %w", j.file.path, j.id.Short(), err)
	}
	if len(data) != int(j.size) {
		return fmt.Errorf("%s: chunk %s is %d bytes, tree says %d", j.file.path, j.id.Short(), len(data), j.size)
	}
	if _, err := j.file.f.WriteAt(data, j.off); err != nil {
		return fmt.Errorf("%s: %w", j.file.path, err)
	}
	return nil
}

func (f *fetcher) firstErr() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.err
}

func (f *fetcher) fail(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err == nil {
		f.err = err
	}
}

func (f *fetcher) wait() error {
	close(f.jobs)
	f.wg.Wait()
	return f.firstErr()
}

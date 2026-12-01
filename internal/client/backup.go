package client

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"

	pb "github.com/KartikeyaBomb/vaultline/gen/vaultline/v1"
	"github.com/KartikeyaBomb/vaultline/internal/chunker"
	"github.com/KartikeyaBomb/vaultline/internal/hash"
	"github.com/KartikeyaBomb/vaultline/internal/tree"
)

// Backup stores the directory tree at dir and returns the root tree node's
// ID. Nothing refers to the stored chunks until the caller records the root
// in a catalog, which it should only do after Backup succeeds.
//
// The metadata of dir itself (its mode and mtime) is not recorded; only its
// contents are.
func Backup(ctx context.Context, store ChunkStore, dir string, opts Options) (hash.ChunkID, Stats, error) {
	opts = opts.withDefaults()
	fi, err := os.Stat(dir)
	if err != nil {
		return hash.ChunkID{}, Stats{}, fmt.Errorf("backup: %w", err)
	}
	if !fi.IsDir() {
		return hash.ChunkID{}, Stats{}, fmt.Errorf("backup: %s is not a directory", dir)
	}
	ch, err := chunker.New(nil, opts.Chunker)
	if err != nil {
		return hash.ChunkID{}, Stats{}, err
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	b := &backup{
		ctx:     ctx,
		opts:    opts,
		chunker: ch,
		up:      newUploader(ctx, store, opts.Workers),
	}
	root, walkErr := b.dir(dir)
	if walkErr != nil {
		cancel() // stop the workers early
	}
	upErr := b.up.wait()
	b.stats.NewChunks = b.up.newChunks.Load()
	b.stats.NewBytes = b.up.newBytes.Load()
	if err := errors.Join(walkErr, upErr); err != nil {
		return hash.ChunkID{}, b.stats, fmt.Errorf("backup: %w", err)
	}
	return root, b.stats, nil
}

type backup struct {
	ctx     context.Context
	opts    Options
	chunker *chunker.Chunker
	up      *uploader
	stats   Stats
}

// dir stores the tree below path and returns the ID of its tree node.
func (b *backup) dir(path string) (hash.ChunkID, error) {
	ents, err := os.ReadDir(path)
	if err != nil {
		return hash.ChunkID{}, err
	}
	node := &pb.TreeNode{Entries: make([]*pb.Entry, 0, len(ents))}
	for _, de := range ents {
		if err := b.ctx.Err(); err != nil {
			return hash.ChunkID{}, err
		}
		p := filepath.Join(path, de.Name())
		e, err := b.entry(p, de)
		if errors.Is(err, fs.ErrNotExist) {
			// Deleted between ReadDir and now. Normal on a live filesystem.
			b.opts.Log.Warn("skipping file that vanished during backup", "path", p)
			b.stats.Skipped++
			continue
		}
		if err != nil {
			return hash.ChunkID{}, err
		}
		if e != nil {
			node.Entries = append(node.Entries, e)
		}
	}
	data, id, err := tree.Encode(node)
	if err != nil {
		return hash.ChunkID{}, fmt.Errorf("%s: %w", path, err)
	}
	return id, b.up.put(id, data)
}

// entry builds the tree entry for p. It returns nil for types that aren't
// backed up.
func (b *backup) entry(p string, de fs.DirEntry) (*pb.Entry, error) {
	fi, err := de.Info() // lstat: symlinks are not followed
	if err != nil {
		return nil, err
	}
	e := &pb.Entry{Name: []byte(de.Name()), MtimeNs: fi.ModTime().UnixNano()}
	switch m := fi.Mode(); {
	case m.IsRegular():
		e.Type = pb.EntryType_ENTRY_TYPE_FILE
		e.Mode = unixMode(m)
		if err := b.file(p, e); err != nil {
			return nil, err
		}
		b.stats.Files++
		b.stats.LogicalBytes += int64(e.Size)
	case m.IsDir():
		id, err := b.dir(p)
		if err != nil {
			return nil, err
		}
		e.Type = pb.EntryType_ENTRY_TYPE_DIR
		e.Mode = unixMode(m)
		e.Subtree = id[:]
		b.stats.Dirs++
	case m&fs.ModeSymlink != 0:
		target, err := os.Readlink(p)
		if err != nil {
			return nil, err
		}
		e.Type = pb.EntryType_ENTRY_TYPE_SYMLINK
		e.SymlinkTarget = []byte(target)
		b.stats.Symlinks++
	default:
		b.opts.Log.Warn("skipping unsupported file type", "path", p, "type", m.Type().String())
		b.stats.Skipped++
		return nil, nil
	}
	return e, nil
}

// file chunks the regular file at p and fills in e's chunks and size.
func (b *backup) file(p string, e *pb.Entry) error {
	// O_NOFOLLOW: if p was swapped for a symlink since the lstat, fail
	// rather than back up whatever it points to.
	f, err := os.OpenFile(p, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	b.chunker.Reset(f)
	for {
		c, err := b.chunker.Next()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return fmt.Errorf("%s: %w", p, err)
		}
		id := hash.Sum(c.Data)
		e.Chunks = append(e.Chunks, &pb.ChunkRef{Id: id[:], Size: uint32(len(c.Data))})
		e.Size += uint64(len(c.Data))
		b.stats.ChunkRefs++
		// c.Data is only valid until the next call to Next.
		if err := b.up.put(id, bytes.Clone(c.Data)); err != nil {
			return err
		}
	}
}

// uploader stores chunks on a pool of workers. Each distinct chunk is stored
// at most once per backup.
type uploader struct {
	ctx   context.Context
	store ChunkStore
	jobs  chan upload
	wg    sync.WaitGroup

	mu   sync.Mutex
	seen map[hash.ChunkID]struct{}
	err  error

	newChunks, newBytes atomic.Int64
}

type upload struct {
	id   hash.ChunkID
	data []byte
}

func newUploader(ctx context.Context, store ChunkStore, workers int) *uploader {
	u := &uploader{
		ctx:   ctx,
		store: store,
		jobs:  make(chan upload, 2*workers),
		seen:  make(map[hash.ChunkID]struct{}),
	}
	for range workers {
		u.wg.Add(1)
		go u.work()
	}
	return u
}

// put queues data for storing under id. It returns an error if an earlier
// upload failed or ctx is done.
func (u *uploader) put(id hash.ChunkID, data []byte) error {
	u.mu.Lock()
	err := u.err
	_, dup := u.seen[id]
	if !dup {
		u.seen[id] = struct{}{}
	}
	u.mu.Unlock()
	if err != nil || dup {
		return err
	}
	select {
	case u.jobs <- upload{id, data}:
		return nil
	case <-u.ctx.Done():
		return u.ctx.Err()
	}
}

func (u *uploader) work() {
	defer u.wg.Done()
	for j := range u.jobs {
		if u.failed() {
			continue // drain
		}
		written, err := u.store.Put(j.id, j.data)
		if err != nil {
			u.fail(fmt.Errorf("store chunk %s: %w", j.id.Short(), err))
			continue
		}
		if written {
			u.newChunks.Add(1)
			u.newBytes.Add(int64(len(j.data)))
		}
	}
}

func (u *uploader) failed() bool {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.err != nil || u.ctx.Err() != nil
}

func (u *uploader) fail(err error) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.err == nil {
		u.err = err
	}
}

// wait stops accepting uploads, waits for queued ones, and returns the first
// error.
func (u *uploader) wait() error {
	close(u.jobs)
	u.wg.Wait()
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.err
}

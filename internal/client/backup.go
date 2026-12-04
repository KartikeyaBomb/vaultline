package client

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/sync/semaphore"

	pb "github.com/KartikeyaBomb/vaultline/gen/vaultline/v1"
	"github.com/KartikeyaBomb/vaultline/internal/chunker"
	"github.com/KartikeyaBomb/vaultline/internal/fileindex"
	"github.com/KartikeyaBomb/vaultline/internal/hash"
	"github.com/KartikeyaBomb/vaultline/internal/tree"
)

// racyWindow covers filesystem timestamp granularity (1 s on HFS+, a few ms
// on ext4). A file whose mtime or ctime falls within this window before the
// backup started could be modified again without either timestamp changing,
// so it is never trusted as unchanged by the next backup. Same idea as
// git's "racily clean" index entries.
var racyWindow = time.Second

// Parent is the previous snapshot of the same dataset. Backup reuses the
// chunk lists of files that haven't changed since.
type Parent struct {
	Root hash.ChunkID
	// CreatedAt is when the parent backup started. Files modified shortly
	// before it are re-read (see racyWindow).
	CreatedAt time.Time
	// Index is the parent's file index, if the client still has it. With an
	// index, a file is unchanged when its size, mtime, ctime and inode all
	// match. Without one, Backup falls back to the parent's tree nodes, which
	// only record size and mtime.
	Index *fileindex.Index
}

// Result is the outcome of a successful backup.
type Result struct {
	Root  hash.ChunkID
	Stats Stats
	// Index describes the files this backup saw. Save it, tagged with the
	// new snapshot's ID, to speed up the next backup.
	Index *fileindex.Index
}

// Backup stores the directory tree at dir and returns the root tree node's
// ID. Nothing refers to the stored chunks until the caller records the root
// in a catalog, which it should only do after Backup succeeds.
//
// The metadata of dir itself (its mode and mtime) is not recorded; only its
// contents are.
func Backup(ctx context.Context, store ChunkStore, dir string, opts Options) (Result, error) {
	opts = opts.withDefaults()
	start := time.Now()
	fi, err := os.Stat(dir)
	if err != nil {
		return Result{}, fmt.Errorf("backup: %w", err)
	}
	if !fi.IsDir() {
		return Result{}, fmt.Errorf("backup: %s is not a directory", dir)
	}
	ch, err := chunker.New(nil, opts.Chunker)
	if err != nil {
		return Result{}, err
	}
	var exclude []fs.FileInfo
	for _, p := range opts.Exclude {
		if xi, err := os.Stat(p); err == nil {
			exclude = append(exclude, xi)
		}
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	b := &backup{
		ctx:     ctx,
		opts:    opts,
		store:   store,
		chunker: ch,
		up:      newUploader(ctx, store, opts.PutWorkers),
		start:   start,
		exclude: exclude,
		index:   fileindex.New(),
	}
	var prev *pb.TreeNode
	if p := opts.Parent; p != nil {
		b.parent = p
		if p.Index == nil {
			// No index: compare against the parent's trees instead.
			prev = b.loadTree(p.Root, ".")
		}
	}
	root, walkErr := b.dir(dir, "", prev)
	if walkErr != nil {
		cancel() // stop the workers early
	}
	upErr := b.up.wait()
	b.stats.NewChunks = b.up.newChunks.Load()
	b.stats.NewBytes = b.up.newBytes.Load()
	b.stats.NewTrees = b.up.newTrees.Load()
	b.stats.NewTreeBytes = b.up.newTreeBytes.Load()
	b.stats.Duration = time.Since(start)
	if err := errors.Join(walkErr, upErr); err != nil {
		return Result{Stats: b.stats}, fmt.Errorf("backup: %w", err)
	}
	return Result{Root: root, Stats: b.stats, Index: b.index}, nil
}

type backup struct {
	ctx     context.Context
	opts    Options
	store   ChunkStore
	chunker *chunker.Chunker
	up      *uploader
	start   time.Time
	exclude []fs.FileInfo
	parent  *Parent
	index   *fileindex.Index // being built for the next backup
	stats   Stats
}

// dir stores the tree below path and returns the ID of its tree node. rel is
// path relative to the backup root ("" for the root), and prev is the
// parent snapshot's node for the same directory, or nil.
func (b *backup) dir(path, rel string, prev *pb.TreeNode) (hash.ChunkID, error) {
	ents, err := os.ReadDir(path)
	if err != nil {
		return hash.ChunkID{}, err
	}
	node := &pb.TreeNode{Entries: make([]*pb.Entry, 0, len(ents))}
	for _, de := range ents {
		if err := b.ctx.Err(); err != nil {
			return hash.ChunkID{}, err
		}
		e, err := b.entry(filepath.Join(path, de.Name()), joinRel(rel, de.Name()), de, prev)
		if errors.Is(err, fs.ErrNotExist) {
			// Deleted between ReadDir and now. Normal on a live filesystem.
			b.opts.Log.Warn("skipping file that vanished during backup", "path", filepath.Join(path, de.Name()))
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
	return id, b.up.put(id, data, true)
}

func joinRel(rel, name string) string {
	if rel == "" {
		return name
	}
	return path.Join(rel, name)
}

// entry builds the tree entry for p. It returns nil for entries that aren't
// backed up.
func (b *backup) entry(p, rel string, de fs.DirEntry, prev *pb.TreeNode) (*pb.Entry, error) {
	fi, err := de.Info() // lstat: symlinks are not followed
	if err != nil {
		return nil, err
	}
	e := &pb.Entry{Name: []byte(de.Name()), MtimeNs: fi.ModTime().UnixNano()}
	switch m := fi.Mode(); {
	case m.IsRegular():
		e.Type = pb.EntryType_ENTRY_TYPE_FILE
		e.Mode = unixMode(m)
		if err := b.regular(p, rel, fi, e, prev); err != nil {
			return nil, err
		}
		b.stats.Files++
		b.stats.LogicalBytes += int64(e.Size)
	case m.IsDir():
		for _, x := range b.exclude {
			if os.SameFile(fi, x) {
				b.opts.Log.Info("excluding directory", "path", p)
				b.stats.Excluded++
				return nil, nil
			}
		}
		var sub *pb.TreeNode
		if pe := findEntry(prev, e.Name); pe != nil && pe.Type == pb.EntryType_ENTRY_TYPE_DIR {
			sub = b.loadTree(tree.ChunkID(pe.Subtree), rel)
		}
		id, err := b.dir(p, rel, sub)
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

// regular fills in e for the regular file at p, reusing the parent's chunk
// list if the file is unchanged and reading it otherwise.
func (b *backup) regular(p, rel string, fi fs.FileInfo, e *pb.Entry, prev *pb.TreeNode) error {
	ino, ctime := statExtra(fi)
	cur := fileindex.File{Size: fi.Size(), MtimeNs: e.MtimeNs, CtimeNs: ctime, Inode: ino}

	chunks, known, unchanged := b.lookup(rel, e.Name, cur, prev)
	stable := true
	if unchanged {
		e.Chunks = chunks
		for _, c := range chunks {
			e.Size += uint64(c.Size)
		}
		b.stats.FilesUnchanged++
		b.stats.ChunkRefs += int64(len(chunks))
	} else {
		var err error
		if stable, err = b.read(p, e, fi); err != nil {
			return err
		}
		if known {
			b.stats.FilesChanged++
		} else {
			b.stats.FilesNew++
		}
	}
	if !stable || b.racy(cur.MtimeNs) || b.racy(cur.CtimeNs) {
		cur.Recheck = true
	} else {
		cur.Chunks = make([]fileindex.Chunk, len(e.Chunks))
		for i, c := range e.Chunks {
			cur.Chunks[i] = fileindex.Chunk{ID: tree.ChunkID(c.Id), Size: c.Size}
		}
	}
	b.index.Files[rel] = cur
	return nil
}

// racy reports whether a timestamp is too close to (or after) the start of
// this backup to prove a later change would be visible.
func (b *backup) racy(ns int64) bool {
	return ns >= b.start.Add(-racyWindow).UnixNano()
}

// lookup finds the file in the parent snapshot. known reports whether the
// parent had a file at that path; unchanged, whether its chunks can be
// reused without reading the file.
func (b *backup) lookup(rel string, name []byte, cur fileindex.File, prev *pb.TreeNode) (chunks []*pb.ChunkRef, known, unchanged bool) {
	if b.parent == nil {
		return nil, false, false
	}
	if ix := b.parent.Index; ix != nil {
		old, ok := ix.Files[rel]
		if !ok {
			return nil, false, false
		}
		if old.Recheck || old.Size != cur.Size || old.MtimeNs != cur.MtimeNs || old.CtimeNs != cur.CtimeNs || old.Inode != cur.Inode {
			return nil, true, false
		}
		chunks = make([]*pb.ChunkRef, len(old.Chunks))
		var total int64
		for i, c := range old.Chunks {
			chunks[i] = &pb.ChunkRef{Id: bytes.Clone(c.ID[:]), Size: c.Size}
			total += int64(c.Size)
		}
		if total != cur.Size { // damaged index entry: don't trust it
			return nil, true, false
		}
		return chunks, true, true
	}
	pe := findEntry(prev, name)
	if pe == nil || pe.Type != pb.EntryType_ENTRY_TYPE_FILE {
		return nil, false, false
	}
	trusted := pe.MtimeNs < b.parent.CreatedAt.Add(-racyWindow).UnixNano()
	if !trusted || int64(pe.Size) != cur.Size || pe.MtimeNs != cur.MtimeNs {
		return nil, true, false
	}
	return pe.Chunks, true, true
}

// findEntry returns the entry called name in n, or nil. Entries are sorted.
func findEntry(n *pb.TreeNode, name []byte) *pb.Entry {
	if n == nil {
		return nil
	}
	i := sort.Search(len(n.Entries), func(i int) bool { return bytes.Compare(n.Entries[i].Name, name) >= 0 })
	if i < len(n.Entries) && bytes.Equal(n.Entries[i].Name, name) {
		return n.Entries[i]
	}
	return nil
}

// loadTree fetches one of the parent's tree nodes. On failure it logs and
// returns nil, so the files below are read again instead of failing the
// backup.
func (b *backup) loadTree(id hash.ChunkID, rel string) *pb.TreeNode {
	data, err := b.store.Get(b.ctx, id)
	if err == nil {
		var n *pb.TreeNode
		if n, err = tree.Decode(data); err == nil {
			return n
		}
	}
	b.opts.Log.Warn("can't read parent snapshot tree; re-reading files", "dir", rel, "tree", id.Short(), "err", err)
	return nil
}

// read chunks the regular file at p and fills in e's chunks and size. stable
// reports whether the file looked the same after reading as in fi; if not,
// it changed during the backup.
func (b *backup) read(p string, e *pb.Entry, fi fs.FileInfo) (stable bool, err error) {
	// O_NOFOLLOW: if p was swapped for a symlink since the lstat, fail
	// rather than back up whatever it points to.
	f, err := os.OpenFile(p, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return false, err
	}
	defer f.Close()
	b.chunker.Reset(f)
	for {
		c, err := b.chunker.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return false, fmt.Errorf("%s: %w", p, err)
		}
		id := hash.Sum(c.Data)
		e.Chunks = append(e.Chunks, &pb.ChunkRef{Id: id[:], Size: uint32(len(c.Data))})
		e.Size += uint64(len(c.Data))
		b.stats.ChunkRefs++
		b.stats.BytesRead += int64(len(c.Data))
		// c.Data is only valid until the next call to Next.
		if err := b.up.put(id, bytes.Clone(c.Data), false); err != nil {
			return false, err
		}
	}
	after, err := f.Stat()
	if err != nil {
		return false, err
	}
	stable = after.Size() == fi.Size() && after.ModTime().Equal(fi.ModTime()) && int64(e.Size) == fi.Size()
	if !stable {
		b.opts.Log.Warn("file changed while it was being backed up", "path", p)
	}
	return stable, nil
}

// Limits on one HasChunks batch. The data of every chunk in the batch is held
// in memory until the batch is checked.
const (
	hasBatchMax      = 4096
	hasBatchMaxBytes = 32 << 20
)

// Limits on one upload call when the store is a BatchPutter: big enough to
// amortize the call, small enough that 32 of them in flight stay bounded.
const (
	putGroupMax      = 64
	putGroupMaxBytes = 4 << 20
)

// maxQueuedBytes bounds chunk data that has been checked and is waiting for
// or being uploaded. Bounding bytes rather than jobs lets the walker keep
// reading while a whole batch uploads, whatever the job size, and caps
// backup memory at about hasBatchMaxBytes + maxQueuedBytes.
const maxQueuedBytes = 64 << 20

// uploader checks chunks against the store in batches with HasChunks and
// stores the missing ones on a pool of workers. Each distinct chunk is
// handled at most once per backup. If the store is a BatchPutter, each
// worker call carries a group of chunks; otherwise one chunk.
//
// put and wait must be called from one goroutine (the walker).
type uploader struct {
	ctx   context.Context
	store ChunkStore
	batch BatchPutter // nil if store doesn't implement it
	jobs  chan []upload
	wg    sync.WaitGroup
	queue *semaphore.Weighted // bytes queued or in flight

	seen         map[hash.ChunkID]struct{}
	pending      []upload
	pendingBytes int

	mu  sync.Mutex
	err error

	newChunks, newBytes, newTrees, newTreeBytes atomic.Int64
}

type upload struct {
	id   hash.ChunkID
	data []byte
	tree bool
}

func newUploader(ctx context.Context, store ChunkStore, workers int) *uploader {
	u := &uploader{
		ctx:   ctx,
		store: store,
		jobs:  make(chan []upload, hasBatchMax),
		seen:  make(map[hash.ChunkID]struct{}),
		queue: semaphore.NewWeighted(maxQueuedBytes),
	}
	u.batch, _ = store.(BatchPutter)
	for range workers {
		u.wg.Add(1)
		go u.work()
	}
	return u
}

// put queues data to be stored under id if the store doesn't already have
// it. It returns an error if an earlier upload failed or ctx is done.
func (u *uploader) put(id hash.ChunkID, data []byte, tree bool) error {
	if err := u.firstErr(); err != nil {
		return err
	}
	if _, dup := u.seen[id]; dup {
		return nil
	}
	u.seen[id] = struct{}{}
	u.pending = append(u.pending, upload{id, data, tree})
	u.pendingBytes += len(data)
	if len(u.pending) >= hasBatchMax || u.pendingBytes >= hasBatchMaxBytes {
		return u.flush()
	}
	return nil
}

// flush checks the pending chunks with one HasChunks call and queues the
// missing ones for upload.
func (u *uploader) flush() error {
	batch := u.pending
	u.pending, u.pendingBytes = nil, 0
	if len(batch) == 0 {
		return nil
	}
	ids := make([]hash.ChunkID, len(batch))
	for i, j := range batch {
		ids[i] = j.id
	}
	have, err := u.store.HasChunks(u.ctx, ids)
	if err == nil && len(have) != len(ids) {
		err = fmt.Errorf("HasChunks returned %d results for %d ids", len(have), len(ids))
	}
	if err != nil {
		err = fmt.Errorf("check chunks: %w", err)
		u.fail(err)
		return err
	}
	var group []upload
	groupBytes := 0
	send := func() error {
		if len(group) == 0 {
			return nil
		}
		// Released by the worker once the group is stored.
		if err := u.queue.Acquire(u.ctx, int64(min(groupBytes, maxQueuedBytes))); err != nil {
			return err
		}
		select {
		case u.jobs <- group:
			group, groupBytes = nil, 0
			return nil
		case <-u.ctx.Done():
			return u.ctx.Err()
		}
	}
	for i, j := range batch {
		if have[i] {
			continue
		}
		group = append(group, j)
		groupBytes += len(j.data)
		if u.batch == nil || len(group) >= putGroupMax || groupBytes >= putGroupMaxBytes {
			if err := send(); err != nil {
				return err
			}
		}
	}
	return send()
}

func (u *uploader) work() {
	defer u.wg.Done()
	for g := range u.jobs {
		u.process(g)
		size := 0
		for _, j := range g {
			size += len(j.data)
		}
		u.queue.Release(int64(min(size, maxQueuedBytes)))
	}
}

// process stores one group and counts what was new.
func (u *uploader) process(g []upload) {
	if u.firstErr() != nil || u.ctx.Err() != nil {
		return // drain
	}
	written, err := u.store1(g)
	if err != nil {
		u.fail(err)
		return
	}
	for i, j := range g {
		switch {
		case !written[i]: // stored by someone else since HasChunks
		case j.tree:
			u.newTrees.Add(1)
			u.newTreeBytes.Add(int64(len(j.data)))
		default:
			u.newChunks.Add(1)
			u.newBytes.Add(int64(len(j.data)))
		}
	}
}

// store1 stores one group with a single call if the store supports it.
func (u *uploader) store1(g []upload) ([]bool, error) {
	if u.batch != nil {
		chunks := make([]Chunk, len(g))
		for i, j := range g {
			chunks[i] = Chunk{ID: j.id, Data: j.data}
		}
		written, err := u.batch.PutBatch(u.ctx, chunks)
		if err == nil && len(written) != len(g) {
			err = fmt.Errorf("PutBatch returned %d results for %d chunks", len(written), len(g))
		}
		if err != nil {
			return nil, fmt.Errorf("store %d chunks: %w", len(g), err)
		}
		return written, nil
	}
	written := make([]bool, len(g))
	for i, j := range g {
		w, err := u.store.Put(u.ctx, j.id, j.data)
		if err != nil {
			return nil, fmt.Errorf("store chunk %s: %w", j.id.Short(), err)
		}
		written[i] = w
	}
	return written, nil
}

func (u *uploader) firstErr() error {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.err
}

func (u *uploader) fail(err error) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.err == nil {
		u.err = err
	}
}

// wait checks and uploads whatever is still pending, waits for all uploads,
// and returns the first error.
func (u *uploader) wait() error {
	var flushErr error
	if u.ctx.Err() == nil && u.firstErr() == nil {
		flushErr = u.flush()
	}
	close(u.jobs)
	u.wg.Wait()
	if err := u.firstErr(); err != nil {
		return err
	}
	return flushErr
}

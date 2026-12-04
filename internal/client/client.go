// Package client implements backup and restore of a directory tree against a
// chunk store.
//
// Backup walks the tree depth-first, splits each regular file into
// content-defined chunks, stores them, and builds tree nodes bottom-up. The
// result is the root tree node's ID. Restore does the reverse.
//
// The store is either a local chunkstore (Local) or a node reached over
// gRPC (package rpc); both implement ChunkStore.
package client

import (
	"context"
	"io/fs"
	"log/slog"
	"time"

	"github.com/KartikeyaBomb/vaultline/internal/chunker"
	"github.com/KartikeyaBomb/vaultline/internal/chunkstore"
	"github.com/KartikeyaBomb/vaultline/internal/hash"
)

// ChunkStore is where chunks are written and read. Implementations must be
// safe for concurrent use, must verify a chunk's hash on Get, and should
// stop work when ctx is done.
type ChunkStore interface {
	Put(ctx context.Context, id hash.ChunkID, data []byte) (written bool, err error)
	Get(ctx context.Context, id hash.ChunkID) ([]byte, error)
	// HasChunks reports, for each id, whether the store has that chunk.
	HasChunks(ctx context.Context, ids []hash.ChunkID) ([]bool, error)
}

// Chunk is a chunk to store.
type Chunk struct {
	ID   hash.ChunkID
	Data []byte
}

// BatchPutter is implemented by stores that take many chunks in one call,
// such as the gRPC client, which streams them. Backup uses it when present.
type BatchPutter interface {
	// PutBatch stores chunks and reports, in order, which ones were new.
	PutBatch(ctx context.Context, chunks []Chunk) (written []bool, err error)
}

// LocalStore adapts a local *chunkstore.Store to ChunkStore. The embedded
// store's other methods (Delete, Iterate, Usage, ...) remain available.
type LocalStore struct {
	*chunkstore.Store
}

// Local wraps s as a ChunkStore.
func Local(s *chunkstore.Store) *LocalStore { return &LocalStore{s} }

// Put implements ChunkStore.
func (l *LocalStore) Put(ctx context.Context, id hash.ChunkID, data []byte) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	return l.Store.Put(id, data)
}

// Get implements ChunkStore.
func (l *LocalStore) Get(ctx context.Context, id hash.ChunkID) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return l.Store.Get(id)
}

// HasChunks implements ChunkStore.
func (l *LocalStore) HasChunks(ctx context.Context, ids []hash.ChunkID) ([]bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return l.Store.HasChunks(ids)
}

// Options configures Backup and Restore. The zero value uses defaults.
type Options struct {
	// Chunker sets the chunk sizes. Zero means chunker.DefaultParams().
	Chunker chunker.Params
	// PutWorkers bounds the store calls in flight during backup (each a
	// chunk, or a group of chunks with BatchPutter). Zero means 32.
	PutWorkers int
	// GetWorkers bounds the chunk fetches in flight during restore.
	// Zero means 64.
	GetWorkers int
	// Log receives warnings, such as files skipped during backup.
	// Nil means slog.Default().
	Log *slog.Logger

	// Parent is the dataset's previous snapshot, for incremental backups.
	// Nil makes Backup read every file. Restore ignores it.
	Parent *Parent
	// Exclude lists directories Backup leaves out, such as the chunk store
	// itself when it lives inside the tree being backed up. Restore ignores
	// it.
	Exclude []string
}

func (o Options) withDefaults() Options {
	if o.Chunker == (chunker.Params{}) {
		o.Chunker = chunker.DefaultParams()
	}
	if o.PutWorkers <= 0 {
		o.PutWorkers = 32
	}
	if o.GetWorkers <= 0 {
		o.GetWorkers = 64
	}
	if o.Log == nil {
		o.Log = slog.Default()
	}
	return o
}

// Stats describes the work a backup or restore did.
type Stats struct {
	Files    int64
	Dirs     int64 // not counting the root
	Symlinks int64
	// Skipped counts entries a backup left out: sockets, devices, FIFOs and
	// files that vanished during the walk.
	Skipped int64
	// Excluded counts directories left out because of Options.Exclude.
	Excluded int64
	// LogicalBytes is the total size of all regular files.
	LogicalBytes int64
	// ChunkRefs is the number of file chunk references, including repeats.
	ChunkRefs int64

	// Backup only: how each regular file was handled. FilesUnchanged were
	// taken from the parent snapshot without reading them; FilesChanged
	// existed in the parent but were read again; FilesNew were not in the
	// parent.
	FilesUnchanged int64
	FilesChanged   int64
	FilesNew       int64
	// BytesRead is how much file data the backup actually read.
	BytesRead int64
	// NewChunks and NewBytes count data chunks the backup added to the
	// store; NewTrees and NewTreeBytes count tree nodes. Chunks the store
	// already had are not counted. Byte counts are plaintext, before
	// compression.
	NewChunks    int64
	NewBytes     int64
	NewTrees     int64
	NewTreeBytes int64
	// Duration is how long the backup took.
	Duration time.Duration
}

// Unix permission bits beyond fs.ModePerm.
const (
	modeSetuid = 0o4000
	modeSetgid = 0o2000
	modeSticky = 0o1000
)

// unixMode converts Go's FileMode to Unix permission bits (st_mode & 07777).
func unixMode(m fs.FileMode) uint32 {
	u := uint32(m.Perm())
	if m&fs.ModeSetuid != 0 {
		u |= modeSetuid
	}
	if m&fs.ModeSetgid != 0 {
		u |= modeSetgid
	}
	if m&fs.ModeSticky != 0 {
		u |= modeSticky
	}
	return u
}

// fileMode converts Unix permission bits back to a FileMode for os.Chmod.
func fileMode(u uint32) fs.FileMode {
	m := fs.FileMode(u) & fs.ModePerm
	if u&modeSetuid != 0 {
		m |= fs.ModeSetuid
	}
	if u&modeSetgid != 0 {
		m |= fs.ModeSetgid
	}
	if u&modeSticky != 0 {
		m |= fs.ModeSticky
	}
	return m
}

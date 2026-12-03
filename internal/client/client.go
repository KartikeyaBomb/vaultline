// Package client implements backup and restore of a directory tree against a
// chunk store.
//
// Backup walks the tree depth-first, splits each regular file into
// content-defined chunks, stores them, and builds tree nodes bottom-up. The
// result is the root tree node's ID. Restore does the reverse.
//
// In F3 the store is the local chunkstore. The ChunkStore interface is the
// seam where the network client plugs in later (F5).
package client

import (
	"io/fs"
	"log/slog"
	"runtime"
	"time"

	"github.com/KartikeyaBomb/vaultline/internal/chunker"
	"github.com/KartikeyaBomb/vaultline/internal/hash"
)

// ChunkStore is where chunks are written and read. *chunkstore.Store
// implements it. Implementations must be safe for concurrent use and must
// verify a chunk's hash on Get.
type ChunkStore interface {
	Put(id hash.ChunkID, data []byte) (written bool, err error)
	Get(id hash.ChunkID) ([]byte, error)
	// HasChunks reports, for each id, whether the store has that chunk.
	HasChunks(ids []hash.ChunkID) ([]bool, error)
}

// Options configures Backup and Restore. The zero value uses defaults.
type Options struct {
	// Chunker sets the chunk sizes. Zero means chunker.DefaultParams().
	Chunker chunker.Params
	// Workers is the number of chunks stored or fetched in parallel.
	// Zero means GOMAXPROCS.
	Workers int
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
	if o.Workers <= 0 {
		o.Workers = runtime.GOMAXPROCS(0)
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

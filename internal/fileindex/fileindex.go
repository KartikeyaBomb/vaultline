// Package fileindex is the client's local cache of what the last backup of a
// dataset saw: for each file, the stat fields used to detect changes and the
// file's chunk list.
//
// The next backup reuses a file's chunk list without reading the file when
// its size, mtime, ctime and inode all still match. ctime matters because
// tools like tar and rsync -t can rewrite a file and then set its mtime back,
// but nothing can set ctime by hand.
//
// The index is only a cache. Each one names the snapshot it was built from,
// and the client ignores it unless that is the dataset's latest snapshot in
// the store being backed up to. Losing or deleting it only makes the next
// backup slower.
package fileindex

import (
	"bufio"
	"encoding/gob"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/KartikeyaBomb/vaultline/internal/hash"
)

// version is bumped whenever Index's encoding changes. Older files are
// ignored, which just costs one full re-read.
const version = 1

// Index maps a file's path, relative to the backup root and slash-separated,
// to what the backup recorded for it.
type Index struct {
	Version    int
	SnapshotID string
	Files      map[string]File
}

// File is one regular file's state at backup time.
type File struct {
	Size    int64
	MtimeNs int64
	CtimeNs int64
	Inode   uint64
	Chunks  []Chunk
	// Recheck means the next backup must read the file even if its stat
	// fields match, because a change could have gone unseen: it was modified
	// too close to the backup's start, or while it was being read. Chunks is
	// empty when Recheck is set.
	Recheck bool
}

// Chunk is one chunk of a file, in order.
type Chunk struct {
	ID   hash.ChunkID
	Size uint32
}

// New returns an empty index.
func New() *Index {
	return &Index{Version: version, Files: make(map[string]File)}
}

// Path returns the index file for dataset in cacheDir. Every byte outside
// [A-Za-z0-9_-] is escaped as %XX, so distinct names always map to distinct,
// safe file names.
func Path(cacheDir, dataset string) string {
	var b strings.Builder
	for i := 0; i < len(dataset); i++ {
		c := dataset[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '-', c == '_':
			b.WriteByte(c)
		default:
			fmt.Fprintf(&b, "%%%02x", c)
		}
	}
	return filepath.Join(cacheDir, b.String()+".idx")
}

// Load reads the index at path. A missing file returns os.ErrNotExist; an
// index from an older version of the format returns ErrStale.
func Load(path string) (*Index, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	ix := &Index{}
	if err := gob.NewDecoder(bufio.NewReader(f)).Decode(ix); err != nil {
		return nil, fmt.Errorf("fileindex: read %s: %w", path, err)
	}
	if ix.Version != version {
		return nil, fmt.Errorf("%w: %s has version %d, want %d", ErrStale, path, ix.Version, version)
	}
	if ix.Files == nil {
		ix.Files = make(map[string]File)
	}
	return ix, nil
}

// ErrStale is returned by Load for an index written by an incompatible
// version.
var ErrStale = errors.New("fileindex: stale index")

// Save writes ix to path atomically, creating the directory if needed.
// The index is a cache, so it is not fsynced: after a crash the worst case is
// a missing or old index, which the next backup detects and ignores.
func (ix *Index) Save(path string) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("fileindex: %w", err)
	}
	tmp, err := os.CreateTemp(dir, filepath.Base(path)+".tmp-*")
	if err != nil {
		return fmt.Errorf("fileindex: %w", err)
	}
	defer os.Remove(tmp.Name()) // no-op after a successful rename
	w := bufio.NewWriterSize(tmp, 1<<20)
	if err := gob.NewEncoder(w).Encode(ix); err != nil {
		tmp.Close()
		return fmt.Errorf("fileindex: encode: %w", err)
	}
	if err := w.Flush(); err != nil {
		tmp.Close()
		return fmt.Errorf("fileindex: write: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("fileindex: %w", err)
	}
	if err := os.Rename(tmp.Name(), path); err != nil {
		return fmt.Errorf("fileindex: %w", err)
	}
	return nil
}

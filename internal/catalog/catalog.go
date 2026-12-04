// Package catalog is a single-node snapshot catalog kept in a JSON file.
//
// It is a stand-in until F6, when snapshot records move into the Raft FSM.
// Updates are read-modify-write under an exclusive flock and are written
// atomically (temp file, fsync, rename, dir fsync), so concurrent backups to
// the same store don't lose each other's records and a crash never leaves a
// half-written catalog.
package catalog

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/oklog/ulid/v2"

	"github.com/KartikeyaBomb/vaultline/internal/hash"
)

// FileName is the catalog's file name inside the store directory.
const FileName = "catalog.json"

const lockName = "catalog.lock"

// ErrNotFound is returned when no snapshot matches a reference.
var ErrNotFound = errors.New("catalog: snapshot not found")

// ErrAmbiguous is returned when an ID prefix matches several snapshots.
var ErrAmbiguous = errors.New("catalog: ambiguous snapshot id prefix")

// ErrDuplicate is returned by Add when the snapshot ID is already taken.
var ErrDuplicate = errors.New("catalog: duplicate snapshot id")

// Snapshot is one backup of a dataset.
type Snapshot struct {
	ID        string       `json:"id"` // ULID, sortable by creation time
	Dataset   string       `json:"dataset"`
	Root      hash.ChunkID `json:"root"` // root tree node
	Parent    string       `json:"parent,omitempty"`
	Source    string       `json:"source"` // absolute path that was backed up
	CreatedAt time.Time    `json:"created_at"`

	Files        int64 `json:"files"`
	Dirs         int64 `json:"dirs"`
	Symlinks     int64 `json:"symlinks"`
	LogicalBytes int64 `json:"logical_bytes"` // total size of all files

	// How the backup handled each file: taken from the parent without
	// reading, read again although it was in the parent, or not in the
	// parent at all. BytesRead is how much file data was actually read.
	FilesUnchanged int64 `json:"files_unchanged"`
	FilesChanged   int64 `json:"files_changed"`
	FilesNew       int64 `json:"files_new"`
	BytesRead      int64 `json:"bytes_read"`

	// What the backup added to the store, as plaintext before compression.
	NewChunks    int64 `json:"new_chunks"` // data chunks
	NewBytes     int64 `json:"new_bytes"`
	NewTrees     int64 `json:"new_trees"` // tree nodes
	NewTreeBytes int64 `json:"new_tree_bytes"`

	DurationMs int64 `json:"duration_ms"`
}

type file struct {
	Version   int        `json:"version"`
	Snapshots []Snapshot `json:"snapshots"`
}

// Catalog is the snapshot catalog of one store directory.
type Catalog struct {
	dir string
}

// Open returns the catalog in dir. The file is created on first Add.
func Open(dir string) *Catalog { return &Catalog{dir: dir} }

// NewID returns a new snapshot ID.
func NewID() string { return ulid.Make().String() }

// List returns all snapshots, oldest first.
func (c *Catalog) List() ([]Snapshot, error) {
	unlock, err := c.lock(syscall.LOCK_SH)
	if err != nil {
		return nil, err
	}
	defer unlock()
	f, err := c.read()
	return f.Snapshots, err
}

// Latest returns the newest snapshot of dataset, or ErrNotFound.
func (c *Catalog) Latest(dataset string) (Snapshot, error) {
	snaps, err := c.List()
	if err != nil {
		return Snapshot{}, err
	}
	for i := len(snaps) - 1; i >= 0; i-- {
		if snaps[i].Dataset == dataset {
			return snaps[i], nil
		}
	}
	return Snapshot{}, fmt.Errorf("%w: no snapshots of dataset %q", ErrNotFound, dataset)
}

// Find resolves ref, which is a full snapshot ID, a unique prefix of one, or
// "latest" for the newest snapshot of any dataset.
func (c *Catalog) Find(ref string) (Snapshot, error) {
	snaps, err := c.List()
	if err != nil {
		return Snapshot{}, err
	}
	if ref == "latest" {
		if len(snaps) == 0 {
			return Snapshot{}, fmt.Errorf("%w: catalog is empty", ErrNotFound)
		}
		return snaps[len(snaps)-1], nil
	}
	ref = strings.ToUpper(ref)
	var match []Snapshot
	for _, s := range snaps {
		if s.ID == ref {
			return s, nil
		}
		if ref != "" && strings.HasPrefix(s.ID, ref) {
			match = append(match, s)
		}
	}
	switch len(match) {
	case 0:
		return Snapshot{}, fmt.Errorf("%w: %q", ErrNotFound, ref)
	case 1:
		return match[0], nil
	default:
		return Snapshot{}, fmt.Errorf("%w: %q matches %d snapshots", ErrAmbiguous, ref, len(match))
	}
}

// Add records s, keeping the list sorted by ID (creation time).
func (c *Catalog) Add(s Snapshot) error {
	unlock, err := c.lock(syscall.LOCK_EX)
	if err != nil {
		return err
	}
	defer unlock()
	f, err := c.read()
	if err != nil {
		return err
	}
	for _, old := range f.Snapshots {
		if old.ID == s.ID {
			return fmt.Errorf("%w: %s", ErrDuplicate, s.ID)
		}
	}
	f.Snapshots = append(f.Snapshots, s)
	sort.Slice(f.Snapshots, func(i, j int) bool { return f.Snapshots[i].ID < f.Snapshots[j].ID })
	return c.write(f)
}

func (c *Catalog) lock(how int) (unlock func(), err error) {
	if err := os.MkdirAll(c.dir, 0o755); err != nil {
		return nil, fmt.Errorf("catalog: %w", err)
	}
	lf, err := os.OpenFile(filepath.Join(c.dir, lockName), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, fmt.Errorf("catalog: open lock: %w", err)
	}
	if err := syscall.Flock(int(lf.Fd()), how); err != nil {
		lf.Close()
		return nil, fmt.Errorf("catalog: lock: %w", err)
	}
	return func() {
		syscall.Flock(int(lf.Fd()), syscall.LOCK_UN)
		lf.Close()
	}, nil
}

func (c *Catalog) read() (file, error) {
	var f file
	b, err := os.ReadFile(filepath.Join(c.dir, FileName))
	if errors.Is(err, os.ErrNotExist) {
		return file{Version: 1}, nil
	}
	if err != nil {
		return f, fmt.Errorf("catalog: %w", err)
	}
	if err := json.Unmarshal(b, &f); err != nil {
		return f, fmt.Errorf("catalog: parse %s: %w", FileName, err)
	}
	if f.Version != 1 {
		return f, fmt.Errorf("catalog: unsupported version %d", f.Version)
	}
	return f, nil
}

func (c *Catalog) write(f file) error {
	b, err := json.MarshalIndent(f, "", "  ")
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(c.dir, FileName+".tmp-*")
	if err != nil {
		return fmt.Errorf("catalog: %w", err)
	}
	defer os.Remove(tmp.Name()) // no-op after a successful rename
	if _, err := tmp.Write(append(b, '\n')); err != nil {
		tmp.Close()
		return fmt.Errorf("catalog: write: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return fmt.Errorf("catalog: sync: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("catalog: %w", err)
	}
	if err := os.Rename(tmp.Name(), filepath.Join(c.dir, FileName)); err != nil {
		return fmt.Errorf("catalog: %w", err)
	}
	d, err := os.Open(c.dir)
	if err != nil {
		return fmt.Errorf("catalog: %w", err)
	}
	defer d.Close()
	return d.Sync()
}

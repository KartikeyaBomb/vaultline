package client

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"flag"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/KartikeyaBomb/vaultline/internal/chunkstore"
	"github.com/KartikeyaBomb/vaultline/internal/hash"
)

var large = flag.Bool("large", false, "include a 1 GB file in the golden round-trip test")

// randReader is a fast deterministic byte stream (SplitMix64).
type randReader struct{ s uint64 }

func (r *randReader) Read(p []byte) (int, error) {
	var buf [8]byte
	for i := 0; i < len(p); i += 8 {
		r.s += 0x9e3779b97f4a7c15
		z := r.s
		z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
		z = (z ^ (z >> 27)) * 0x94d049bb133111eb
		binary.LittleEndian.PutUint64(buf[:], z^(z>>31))
		copy(p[i:], buf[:])
	}
	return len(p), nil
}

func randBytes(seed uint64, n int) []byte {
	b := make([]byte, n)
	(&randReader{seed}).Read(b)
	return b
}

func writeFile(t *testing.T, path string, data []byte, mode fs.FileMode) {
	t.Helper()
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatal(err)
	}
}

func writeLarge(t *testing.T, path string, seed uint64, size int64) {
	t.Helper()
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := io.CopyN(f, &randReader{seed}, size); err != nil {
		t.Fatal(err)
	}
}

// makeTree builds a source tree covering every case backup must handle.
func makeTree(t *testing.T, root string) {
	t.Helper()
	mkdir := func(rel string) {
		if err := os.MkdirAll(filepath.Join(root, rel), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	mkdir("a/b/c")
	mkdir("empty_dir")
	mkdir("readonly_dir")
	mkdir("sticky_dir")

	writeFile(t, filepath.Join(root, "empty_file"), nil, 0o644)
	writeFile(t, filepath.Join(root, "hello.txt"), []byte("hello, vaultline\n"), 0o644)
	writeFile(t, filepath.Join(root, "a/script.sh"), []byte("#!/bin/sh\necho hi\n"), 0o755)
	writeFile(t, filepath.Join(root, "a/b/secret"), []byte("shh"), 0o600)
	writeFile(t, filepath.Join(root, "a/b/c/readonly"), []byte("read only"), 0o444)
	writeFile(t, filepath.Join(root, "a/b/c/setuid"), []byte("suid"), 0o4755)
	writeFile(t, filepath.Join(root, "readonly_dir/inside"), []byte("inside a 0555 dir"), 0o644)
	// Many chunks, with a repeated 1 MiB region so the file dedups against itself.
	block := randBytes(1, 1<<20)
	big := append(randBytes(2, 18<<20), block...)
	big = append(big, block...)
	writeFile(t, filepath.Join(root, "a/big.bin"), big, 0o644)
	// Same content as hello.txt in another directory: identical chunks.
	writeFile(t, filepath.Join(root, "a/b/hello-copy.txt"), []byte("hello, vaultline\n"), 0o644)
	if *large {
		writeLarge(t, filepath.Join(root, "huge.bin"), 3, 1<<30)
	}

	for link, target := range map[string]string{
		"link-to-file": "hello.txt",
		"a/link-up":    "../hello.txt",
		"link-to-dir":  "a/b",
		"dangling":     "does/not/exist",
		"absolute":     "/etc/hosts",
	} {
		if err := os.Symlink(target, filepath.Join(root, link)); err != nil {
			t.Fatal(err)
		}
	}
	// Linux allows any bytes in names; macOS (APFS) requires UTF-8.
	if err := os.WriteFile(filepath.Join(root, "bad-\xff\xfe-name"), []byte("x"), 0o644); err != nil {
		t.Logf("skipping non-UTF-8 file name: %v", err)
	}

	// Distinct nanosecond mtimes, set bottom-up so directory mtimes stick.
	var paths []string
	filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			t.Fatal(err)
		}
		if p != root {
			paths = append(paths, p)
		}
		return nil
	})
	base := time.Date(2024, 3, 1, 12, 0, 0, 0, time.UTC)
	for i := len(paths) - 1; i >= 0; i-- {
		ts := unix.NsecToTimespec(base.Add(time.Duration(i)*time.Hour + time.Duration(i*7919+1)).UnixNano())
		if err := unix.UtimesNanoAt(unix.AT_FDCWD, paths[i], []unix.Timespec{ts, ts}, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			t.Fatal(err)
		}
	}
	// Directory modes last, as restore does.
	if err := os.Chmod(filepath.Join(root, "readonly_dir"), 0o555); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(filepath.Join(root, "sticky_dir"), 0o755|fs.ModeSticky); err != nil {
		t.Fatal(err)
	}
	makeRemovable(t, root)
}

// makeRemovable lets t.TempDir's cleanup delete read-only directories.
func makeRemovable(t *testing.T, root string) {
	t.Cleanup(func() {
		filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
			if err == nil && d.IsDir() {
				os.Chmod(p, 0o755)
			}
			return nil
		})
	})
}

// compareTrees checks that want and got have the same entries with the same
// type, mode, mtime, symlink target and contents. The roots' own metadata is
// not compared, because backup doesn't record it.
func compareTrees(t *testing.T, want, got string) {
	t.Helper()
	seen := map[string]bool{}
	err := filepath.WalkDir(want, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(want, p)
		if rel == "." {
			return nil
		}
		seen[rel] = true
		wi, err := os.Lstat(p)
		if err != nil {
			return err
		}
		gi, err := os.Lstat(filepath.Join(got, rel))
		if err != nil {
			t.Errorf("%s: missing from restore: %v", rel, err)
			return nil
		}
		if wi.Mode() != gi.Mode() {
			t.Errorf("%s: mode %v, want %v", rel, gi.Mode(), wi.Mode())
		}
		if !wi.ModTime().Equal(gi.ModTime()) {
			t.Errorf("%s: mtime %v, want %v", rel, gi.ModTime(), wi.ModTime())
		}
		switch {
		case wi.Mode()&fs.ModeSymlink != 0:
			wt, _ := os.Readlink(p)
			gt, _ := os.Readlink(filepath.Join(got, rel))
			if wt != gt {
				t.Errorf("%s: symlink target %q, want %q", rel, gt, wt)
			}
		case wi.Mode().IsRegular():
			if wi.Size() != gi.Size() {
				t.Errorf("%s: size %d, want %d", rel, gi.Size(), wi.Size())
			} else if fileHash(t, p) != fileHash(t, filepath.Join(got, rel)) {
				t.Errorf("%s: contents differ", rel)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	filepath.WalkDir(got, func(p string, d fs.DirEntry, err error) error {
		if rel, _ := filepath.Rel(got, p); err == nil && rel != "." && !seen[rel] {
			t.Errorf("%s: in restore but not in source", rel)
		}
		return nil
	})
}

func fileHash(t *testing.T, p string) [32]byte {
	t.Helper()
	f, err := os.Open(p)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		t.Fatal(err)
	}
	return [32]byte(h.Sum(nil))
}

func openStore(t *testing.T) *LocalStore {
	t.Helper()
	s, err := chunkstore.Open(t.TempDir(), chunkstore.Options{NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return Local(s)
}

// runBackup calls Backup without a parent and returns the root and stats.
func runBackup(ctx context.Context, store ChunkStore, dir string, opts Options) (hash.ChunkID, Stats, error) {
	res, err := Backup(ctx, store, dir, opts)
	return res.Root, res.Stats, err
}

// The F3 golden test: backup → restore → identical tree, and the same tree
// always gets the same root ID.
func TestGoldenRoundTrip(t *testing.T) {
	src := t.TempDir()
	makeTree(t, src)
	store := openStore(t)
	ctx := context.Background()

	root, stats, err := runBackup(ctx, store, src, Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("backup: %+v", stats)
	if stats.Symlinks != 5 || stats.Skipped != 0 || stats.NewChunks == 0 {
		t.Errorf("unexpected stats: %+v", stats)
	}
	if stats.NewBytes >= stats.LogicalBytes {
		t.Errorf("no dedup: stored %d new bytes for %d logical", stats.NewBytes, stats.LogicalBytes)
	}

	again, stats2, err := runBackup(ctx, store, src, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if again != root {
		t.Fatalf("second backup of an unchanged tree: root %s, want %s", again.Short(), root.Short())
	}
	if stats2.NewChunks != 0 || stats2.NewTrees != 0 {
		t.Errorf("second backup stored %d chunks and %d trees, want 0", stats2.NewChunks, stats2.NewTrees)
	}

	dest := filepath.Join(t.TempDir(), "restore")
	rstats, err := Restore(ctx, store, root, dest, Options{})
	if err != nil {
		t.Fatal(err)
	}
	makeRemovable(t, dest)
	if rstats.Files != stats.Files || rstats.Dirs != stats.Dirs || rstats.Symlinks != stats.Symlinks || rstats.LogicalBytes != stats.LogicalBytes {
		t.Errorf("restore stats %+v don't match backup %+v", rstats, stats)
	}
	compareTrees(t, src, dest)

	// Backing up the restored tree gives the same root: every byte and every
	// piece of recorded metadata came back.
	fromRestore, _, err := runBackup(ctx, store, dest, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if fromRestore != root {
		t.Fatalf("backup of restored tree: root %s, want %s", fromRestore.Short(), root.Short())
	}
}

// Changing one file only stores its new chunk and the trees on its path.
func TestChangeOneFile(t *testing.T) {
	src := t.TempDir()
	makeTree(t, src)
	store := openStore(t)
	ctx := context.Background()
	root, _, err := runBackup(ctx, store, src, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(src, "a/b/secret"), []byte("changed"), 0o600); err != nil {
		t.Fatal(err)
	}
	root2, stats, err := runBackup(ctx, store, src, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if root2 == root {
		t.Fatal("root unchanged after editing a file")
	}
	// 1 data chunk + tree nodes for a/b, a and the root.
	if stats.NewChunks != 1 || stats.NewTrees != 3 {
		t.Errorf("stored %d chunks and %d trees, want 1 and 3", stats.NewChunks, stats.NewTrees)
	}
}

func TestUnsupportedTypesSkipped(t *testing.T) {
	src := t.TempDir()
	if err := syscall.Mkfifo(filepath.Join(src, "fifo"), 0o644); err != nil {
		t.Skipf("mkfifo: %v", err)
	}
	writeFile(t, filepath.Join(src, "file"), []byte("x"), 0o644)
	_, stats, err := runBackup(context.Background(), openStore(t), src, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if stats.Files != 1 || stats.Skipped != 1 {
		t.Fatalf("stats %+v, want 1 file and 1 skipped", stats)
	}
}

func TestEmptyTree(t *testing.T) {
	store := openStore(t)
	root, stats, err := runBackup(context.Background(), store, t.TempDir(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	if stats.Files != 0 || stats.NewChunks != 0 || stats.NewTrees != 1 {
		t.Fatalf("stats %+v, want only the empty root tree", stats)
	}
	dest := filepath.Join(t.TempDir(), "out")
	if _, err := Restore(context.Background(), store, root, dest, Options{}); err != nil {
		t.Fatal(err)
	}
	if ents, _ := os.ReadDir(dest); len(ents) != 0 {
		t.Fatalf("restored %d entries from an empty tree", len(ents))
	}
}

func TestRestoreRefusesNonEmptyDest(t *testing.T) {
	store := openStore(t)
	src := t.TempDir()
	writeFile(t, filepath.Join(src, "f"), []byte("x"), 0o644)
	root, _, err := runBackup(context.Background(), store, src, Options{})
	if err != nil {
		t.Fatal(err)
	}
	dest := t.TempDir()
	writeFile(t, filepath.Join(dest, "existing"), []byte("keep me"), 0o644)
	if _, err := Restore(context.Background(), store, root, dest, Options{}); err == nil {
		t.Fatal("restore into a non-empty directory succeeded")
	}
	if b, _ := os.ReadFile(filepath.Join(dest, "existing")); string(b) != "keep me" {
		t.Fatal("existing file was touched")
	}
}

// A corrupt or missing chunk fails the restore with a clear error.
func TestRestoreDetectsBadChunks(t *testing.T) {
	src := t.TempDir()
	data := randBytes(5, 2<<20)
	writeFile(t, filepath.Join(src, "f"), data, 0o644)

	for _, tc := range []struct {
		name    string
		break_  func(s *LocalStore, id hash.ChunkID) error
		wantErr error
	}{
		{"missing", func(s *LocalStore, id hash.ChunkID) error { return s.Delete(id) }, chunkstore.ErrNotFound},
		{"corrupt", corruptChunk, chunkstore.ErrCorrupt},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := openStore(t)
			root, _, err := runBackup(context.Background(), store, src, Options{})
			if err != nil {
				t.Fatal(err)
			}
			// Break the chunk holding the start of the file.
			if err := tc.break_(store, hash.Sum(firstChunk(t, data))); err != nil {
				t.Fatal(err)
			}
			_, err = Restore(context.Background(), store, root, filepath.Join(t.TempDir(), "out"), Options{})
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("got %v, want %v", err, tc.wantErr)
			}
		})
	}
}

func firstChunk(t *testing.T, data []byte) []byte {
	t.Helper()
	var first []byte
	s := &recordingStore{put: func(id hash.ChunkID, d []byte) {
		if first == nil && bytes.HasPrefix(data, d) {
			first = d
		}
	}}
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "f"), data, 0o644)
	if _, _, err := runBackup(context.Background(), s, dir, Options{PutWorkers: 1}); err != nil {
		t.Fatal(err)
	}
	return first
}

type recordingStore struct {
	put func(hash.ChunkID, []byte)
}

func (s *recordingStore) Put(_ context.Context, id hash.ChunkID, d []byte) (bool, error) {
	s.put(id, d)
	return true, nil
}
func (s *recordingStore) Get(context.Context, hash.ChunkID) ([]byte, error) {
	return nil, chunkstore.ErrNotFound
}
func (s *recordingStore) HasChunks(_ context.Context, ids []hash.ChunkID) ([]bool, error) {
	return make([]bool, len(ids)), nil
}

// corruptChunk flips a byte in the chunk's file on disk.
func corruptChunk(s *LocalStore, id hash.ChunkID) error {
	h := id.String()
	p := filepath.Join(s.Root(), "chunks", h[0:2], h[2:4], h)
	b, err := os.ReadFile(p)
	if err != nil {
		return err
	}
	b[len(b)/2] ^= 0xff
	return os.WriteFile(p, b, 0o644)
}

// A failing store fails the backup instead of producing a root.
func TestBackupStoreError(t *testing.T) {
	src := t.TempDir()
	writeFile(t, filepath.Join(src, "f"), randBytes(6, 1<<20), 0o644)
	boom := errors.New("disk on fire")
	s := &failingStore{err: boom}
	if _, _, err := runBackup(context.Background(), s, src, Options{}); !errors.Is(err, boom) {
		t.Fatalf("got %v, want %v", err, boom)
	}
}

type failingStore struct{ err error }

func (s *failingStore) Put(context.Context, hash.ChunkID, []byte) (bool, error) { return false, s.err }
func (s *failingStore) Get(context.Context, hash.ChunkID) ([]byte, error)       { return nil, s.err }
func (s *failingStore) HasChunks(_ context.Context, ids []hash.ChunkID) ([]bool, error) {
	return make([]bool, len(ids)), nil // so that Put is reached and fails
}

func TestCancel(t *testing.T) {
	src := t.TempDir()
	writeFile(t, filepath.Join(src, "f"), randBytes(7, 4<<20), 0o644)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, err := runBackup(ctx, openStore(t), src, Options{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want context.Canceled", err)
	}
}

func TestModeConversion(t *testing.T) {
	for _, u := range []uint32{0, 0o644, 0o755, 0o4755, 0o2750, 0o1777, 0o7777} {
		if got := unixMode(fileMode(u)); got != u {
			t.Errorf("round trip of %o gave %o", u, got)
		}
	}
}

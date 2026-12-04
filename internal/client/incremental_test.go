package client

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/KartikeyaBomb/vaultline/internal/chunkstore"
	"github.com/KartikeyaBomb/vaultline/internal/hash"
)

// noRacyWindow lets tests trust files they created a moment ago. Tests that
// use it must not run in parallel.
func noRacyWindow(t *testing.T) {
	old := racyWindow
	racyWindow = 0
	t.Cleanup(func() { racyWindow = old })
}

// backupWithParent runs a backup whose parent is prev, the result of an
// earlier backup that started at prevStart. With useIndex false the parent's
// index is dropped, so Backup has to compare against the parent's trees.
func backupWithParent(t *testing.T, store ChunkStore, dir string, prev Result, prevStart time.Time, useIndex bool) Result {
	t.Helper()
	p := &Parent{Root: prev.Root, CreatedAt: prevStart}
	if useIndex {
		p.Index = prev.Index
	}
	res, err := Backup(context.Background(), store, dir, Options{Parent: p})
	if err != nil {
		t.Fatal(err)
	}
	return res
}

func firstBackup(t *testing.T, store ChunkStore, dir string) (Result, time.Time) {
	t.Helper()
	start := time.Now()
	res, err := Backup(context.Background(), store, dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	return res, start
}

func TestUnchangedBackupReadsNothing(t *testing.T) {
	noRacyWindow(t)
	src := t.TempDir()
	makeTree(t, src)
	store := openStore(t)
	first, start := firstBackup(t, store, src)
	if first.Stats.FilesNew != first.Stats.Files || first.Stats.BytesRead != first.Stats.LogicalBytes {
		t.Fatalf("first backup should read everything: %+v", first.Stats)
	}

	for _, useIndex := range []bool{true, false} {
		t.Run(fmt.Sprintf("index=%v", useIndex), func(t *testing.T) {
			res := backupWithParent(t, store, src, first, start, useIndex)
			st := res.Stats
			if res.Root != first.Root {
				t.Fatalf("root changed: %s, want %s", res.Root.Short(), first.Root.Short())
			}
			if st.BytesRead != 0 || st.FilesUnchanged != st.Files || st.FilesChanged != 0 || st.FilesNew != 0 {
				t.Fatalf("unchanged tree was re-read: %+v", st)
			}
			if st.NewChunks != 0 || st.NewTrees != 0 {
				t.Fatalf("stored %d chunks and %d trees, want 0", st.NewChunks, st.NewTrees)
			}
			if st.LogicalBytes != first.Stats.LogicalBytes || st.ChunkRefs != first.Stats.ChunkRefs {
				t.Fatalf("stats differ from the first backup: %+v vs %+v", st, first.Stats)
			}
		})
	}
}

// Appending to 1 file in 1,000 reads only that file and stores about 1–2
// new data chunks.
func TestAppendOneFileInThousand(t *testing.T) {
	noRacyWindow(t)
	src := t.TempDir()
	for i := range 1000 {
		dir := filepath.Join(src, fmt.Sprintf("d%02d", i/50))
		os.MkdirAll(dir, 0o755)
		size := 1024 + (i*7919)%(60<<10)
		if i == 500 {
			size = 1 << 20 // a file big enough to span many chunks
		}
		writeFile(t, filepath.Join(dir, fmt.Sprintf("f%04d", i)), randBytes(uint64(i), size), 0o644)
	}
	store := openStore(t)
	first, start := firstBackup(t, store, src)

	target := filepath.Join(src, "d10", "f0500")
	f, err := os.OpenFile(target, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	f.Write(randBytes(9999, 10<<10))
	f.Close()

	for _, useIndex := range []bool{true, false} {
		t.Run(fmt.Sprintf("index=%v", useIndex), func(t *testing.T) {
			// Each case gets its own copy of the store as it was after the
			// first backup, so the first case's uploads don't hide the second's.
			res := backupWithParent(t, freshCopy(t, store), src, first, start, useIndex)
			st := res.Stats
			if st.FilesChanged != 1 || st.FilesUnchanged != 999 || st.FilesNew != 0 {
				t.Fatalf("files: %d changed, %d unchanged, %d new; want 1, 999, 0", st.FilesChanged, st.FilesUnchanged, st.FilesNew)
			}
			if want := int64(1<<20 + 10<<10); st.BytesRead != want {
				t.Fatalf("read %d bytes, want %d (just the changed file)", st.BytesRead, want)
			}
			if st.NewChunks < 1 || st.NewChunks > 2 {
				t.Fatalf("stored %d new data chunks (%d bytes), want 1–2", st.NewChunks, st.NewBytes)
			}
			t.Logf("new data: %d chunks, %d bytes; new trees: %d", st.NewChunks, st.NewBytes, st.NewTrees)
		})
	}
}

// freshCopy returns a new store holding every chunk in src, so each subtest
// starts from the same state.
func freshCopy(t *testing.T, src *LocalStore) *LocalStore {
	t.Helper()
	dst := openStore(t)
	err := src.Iterate(func(id hash.ChunkID) error {
		data, err := src.Store.Get(id)
		if err != nil {
			return err
		}
		_, err = dst.Store.Put(id, data)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return dst
}

// Inserting bytes at the start of a large file only adds O(1) new chunks:
// content-defined chunking resynchronizes right after the edit.
func TestInsertAtStartOfLargeFile(t *testing.T) {
	noRacyWindow(t)
	src := t.TempDir()
	data := randBytes(42, 32<<20)
	p := filepath.Join(src, "large.bin")
	writeFile(t, p, data, 0o644)
	store := openStore(t)
	first, start := firstBackup(t, store, src)

	writeFile(t, p, append([]byte("a few new bytes at the very start\n"), data...), 0o644)
	res := backupWithParent(t, store, src, first, start, true)
	st := res.Stats
	t.Logf("file has %d chunks; edit stored %d new chunks (%d bytes)", st.ChunkRefs, st.NewChunks, st.NewBytes)
	if st.NewChunks > 2 {
		t.Fatalf("insert at start stored %d new chunks, want <= 2", st.NewChunks)
	}
	if st.ChunkRefs < 100 {
		t.Fatalf("only %d chunks; test needs a file with many chunks", st.ChunkRefs)
	}
}

// tar and rsync -t can rewrite a file and put its old mtime back. The index
// catches that through ctime.
func TestRewriteWithSameMtimeDetected(t *testing.T) {
	noRacyWindow(t)
	src := t.TempDir()
	p := filepath.Join(src, "f")
	writeFile(t, p, []byte("version one"), 0o644)
	old := time.Date(2024, 1, 2, 3, 4, 5, 6, time.UTC)
	os.Chtimes(p, old, old)
	store := openStore(t)
	first, start := firstBackup(t, store, src)

	time.Sleep(10 * time.Millisecond) // make sure ctime moves
	writeFile(t, p, []byte("version two"), 0o644)
	os.Chtimes(p, old, old)
	res := backupWithParent(t, store, src, first, start, true)
	if res.Stats.FilesChanged != 1 || res.Root == first.Root {
		t.Fatalf("same-size rewrite with restored mtime was not detected: %+v", res.Stats)
	}
	dest := filepath.Join(t.TempDir(), "out")
	if _, err := Restore(context.Background(), store, res.Root, dest, Options{}); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(filepath.Join(dest, "f")); string(b) != "version two" {
		t.Fatalf("restored %q", b)
	}
}

// A file modified within racyWindow of the backup's start is read again next
// time even though its stat fields match.
func TestRacyFilesAreReread(t *testing.T) {
	src := t.TempDir()
	writeFile(t, filepath.Join(src, "fresh"), []byte("just written"), 0o644)
	old := filepath.Join(src, "old")
	writeFile(t, old, []byte("written long ago"), 0o644)
	long := time.Now().Add(-time.Hour)
	os.Chtimes(old, long, long)

	store := openStore(t)
	first, start := firstBackup(t, store, src)
	if !first.Index.Files["fresh"].Recheck {
		t.Fatal("fresh file not marked for recheck")
	}
	for _, useIndex := range []bool{true, false} {
		t.Run(fmt.Sprintf("index=%v", useIndex), func(t *testing.T) {
			res := backupWithParent(t, store, src, first, start, useIndex)
			st := res.Stats
			// "old" has an old mtime but a fresh ctime (it was created just
			// now), so the index, which checks ctime, re-reads it too. The
			// tree fallback only has mtime, so it trusts "old".
			wantChanged, wantRead := int64(1), int64(len("just written"))
			if useIndex {
				wantChanged, wantRead = 2, int64(len("just written")+len("written long ago"))
			}
			if st.FilesChanged != wantChanged || st.FilesUnchanged != 2-wantChanged || st.BytesRead != wantRead {
				t.Fatalf("want %d files (%d bytes) re-read: %+v", wantChanged, wantRead, st)
			}
		})
	}
}

// If the parent's trees can't be read, Backup reads everything instead of
// failing.
func TestMissingParentTreeFallsBackToReading(t *testing.T) {
	noRacyWindow(t)
	src := t.TempDir()
	makeTree(t, src)
	store := openStore(t)
	first, start := firstBackup(t, store, src)
	if err := store.Delete(first.Root); err != nil {
		t.Fatal(err)
	}
	res := backupWithParent(t, store, src, first, start, false)
	if res.Stats.BytesRead != res.Stats.LogicalBytes || res.Root != first.Root {
		t.Fatalf("fallback: %+v", res.Stats)
	}
}

func TestExclude(t *testing.T) {
	src := t.TempDir()
	writeFile(t, filepath.Join(src, "keep"), []byte("x"), 0o644)
	inner := filepath.Join(src, "store")
	s, err := chunkstore.Open(inner, chunkstore.Options{NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	res, err := Backup(context.Background(), Local(s), src, Options{Exclude: []string{inner}})
	if err != nil {
		t.Fatal(err)
	}
	if res.Stats.Excluded != 1 || res.Stats.Files != 1 || res.Stats.Dirs != 0 {
		t.Fatalf("store dir not excluded: %+v", res.Stats)
	}
}

// countingStore counts calls into a real store.
type countingStore struct {
	*LocalStore
	hasCalls, hasIDs, maxBatch, puts atomic.Int64
}

func (c *countingStore) HasChunks(ctx context.Context, ids []hash.ChunkID) ([]bool, error) {
	c.hasCalls.Add(1)
	c.hasIDs.Add(int64(len(ids)))
	if n := int64(len(ids)); n > c.maxBatch.Load() {
		c.maxBatch.Store(n)
	}
	return c.LocalStore.HasChunks(ctx, ids)
}

func (c *countingStore) Put(ctx context.Context, id hash.ChunkID, data []byte) (bool, error) {
	c.puts.Add(1)
	return c.LocalStore.Put(ctx, id, data)
}

// Backup checks chunks in batches of at most 4,096 and only uploads the
// ones the store is missing.
func TestHasChunksBatching(t *testing.T) {
	src := t.TempDir()
	for i := range 5000 {
		dir := filepath.Join(src, fmt.Sprintf("d%d", i/100))
		os.MkdirAll(dir, 0o755)
		writeFile(t, filepath.Join(dir, fmt.Sprint(i)), []byte(fmt.Sprintf("file %d", i)), 0o644)
	}
	cs := &countingStore{LocalStore: openStore(t)}
	res, err := Backup(context.Background(), cs, src, Options{})
	if err != nil {
		t.Fatal(err)
	}
	total := res.Stats.NewChunks + res.Stats.NewTrees
	if cs.hasIDs.Load() != total || cs.puts.Load() != total {
		t.Fatalf("checked %d ids and put %d chunks, want %d each", cs.hasIDs.Load(), cs.puts.Load(), total)
	}
	if cs.hasCalls.Load() < 2 || cs.maxBatch.Load() > hasBatchMax {
		t.Fatalf("%d HasChunks calls, largest %d; want >= 2 batches of <= %d", cs.hasCalls.Load(), cs.maxBatch.Load(), hasBatchMax)
	}

	// Without a parent every file is read again, but nothing is uploaded.
	cs.puts.Store(0)
	if _, err := Backup(context.Background(), cs, src, Options{}); err != nil {
		t.Fatal(err)
	}
	if cs.puts.Load() != 0 {
		t.Fatalf("second backup uploaded %d chunks the store already had", cs.puts.Load())
	}
}

func TestComputeUsage(t *testing.T) {
	noRacyWindow(t)
	src := t.TempDir()
	a := randBytes(1, 3<<20)
	writeFile(t, filepath.Join(src, "a"), a, 0o644)
	os.MkdirAll(filepath.Join(src, "sub"), 0o755)
	writeFile(t, filepath.Join(src, "sub", "copy-of-a"), a, 0o644)
	store := openStore(t)
	first, start := firstBackup(t, store, src)

	writeFile(t, filepath.Join(src, "b"), randBytes(2, 1<<20), 0o644)
	second := backupWithParent(t, store, src, first, start, true)

	u, err := ComputeUsage(context.Background(), store, []hash.ChunkID{first.Root, second.Root})
	if err != nil {
		t.Fatal(err)
	}
	// Logical: 2 × 3 MiB in the first, plus 1 MiB in the second.
	if want := int64(2*(3<<20) + 2*(3<<20) + 1<<20); u.LogicalBytes != want {
		t.Fatalf("logical %d, want %d", u.LogicalBytes, want)
	}
	// Unique: one copy of a, plus b.
	if want := int64(3<<20 + 1<<20); u.UniqueBytes != want {
		t.Fatalf("unique %d, want %d", u.UniqueBytes, want)
	}
	// Trees: root1, root2 and sub (shared).
	if u.TreeNodes != 3 || u.Snapshots != 2 {
		t.Fatalf("%d tree nodes, %d snapshots; want 3 and 2", u.TreeNodes, u.Snapshots)
	}
	if r := u.DedupRatio(); r < 3.0 || r > 3.25 {
		t.Fatalf("dedup ratio %.3f, want about 13/4", r)
	}
	if (Usage{}).DedupRatio() != 0 {
		t.Fatal("empty usage should have ratio 0")
	}
}

// The F4 headline: a second backup of an unchanged 2,000 MiB (2.1 GB) tree reads no file
// data and finishes in under 2 s. Run with -large.
func TestUnchanged2GBUnderTwoSeconds(t *testing.T) {
	if !*large {
		t.Skip("needs -large")
	}
	noRacyWindow(t)
	src := t.TempDir()
	for d := range 20 {
		dir := filepath.Join(src, fmt.Sprintf("dir%02d", d))
		os.MkdirAll(dir, 0o755)
		for f := range 100 {
			writeLarge(t, filepath.Join(dir, fmt.Sprintf("file%03d", f)), uint64(d*1000+f), 1<<20)
		}
	}
	store := openStore(t)
	first, start := firstBackup(t, store, src)
	t.Logf("first backup: %d files, %d MiB in %s", first.Stats.Files, first.Stats.LogicalBytes>>20, first.Stats.Duration)

	for _, useIndex := range []bool{true, false} {
		res := backupWithParent(t, store, src, first, start, useIndex)
		st := res.Stats
		t.Logf("second backup (index=%v): read %d bytes in %s", useIndex, st.BytesRead, st.Duration)
		if st.BytesRead != 0 || st.LogicalBytes != 2000<<20 {
			t.Fatalf("index=%v: read %d bytes of %d", useIndex, st.BytesRead, st.LogicalBytes)
		}
		if st.Duration > 2*time.Second {
			t.Fatalf("index=%v: took %s, want < 2s", useIndex, st.Duration)
		}
	}
}

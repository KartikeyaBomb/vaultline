package fileindex

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/KartikeyaBomb/vaultline/internal/hash"
)

func TestSaveLoad(t *testing.T) {
	ix := New()
	ix.SnapshotID = "01ABC"
	ix.Files["a/b.txt"] = File{Size: 300, MtimeNs: 1, CtimeNs: 2, Inode: 3, Chunks: []Chunk{
		{ID: hash.Sum([]byte("x")), Size: 100}, {ID: hash.Sum([]byte("y")), Size: 200},
	}}
	ix.Files["empty"] = File{MtimeNs: 5}
	ix.Files["bad-\xff-name"] = File{Size: 1}

	p := Path(t.TempDir(), "home")
	if err := ix.Save(p); err != nil {
		t.Fatal(err)
	}
	got, err := Load(p)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, ix) {
		t.Fatalf("round trip:\n got %+v\nwant %+v", got, ix)
	}

	if _, err := Load(filepath.Join(t.TempDir(), "missing.idx")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing file: %v", err)
	}
}

func TestLoadRejects(t *testing.T) {
	dir := t.TempDir()
	old := New()
	old.Version = version - 1
	p := filepath.Join(dir, "old.idx")
	if err := old.Save(p); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(p); !errors.Is(err, ErrStale) {
		t.Fatalf("old version: got %v, want ErrStale", err)
	}
	garbage := filepath.Join(dir, "garbage.idx")
	os.WriteFile(garbage, []byte("not gob"), 0o600)
	if _, err := Load(garbage); err == nil {
		t.Fatal("garbage loaded")
	}
}

func TestPath(t *testing.T) {
	for dataset, want := range map[string]string{
		"home":       "home.idx",
		"my-docs_2":  "my-docs_2.idx",
		"a/b":        "a%2fb.idx",
		"..":         "%2e%2e.idx",
		"with space": "with%20space.idx",
		"café":       "caf%c3%a9.idx",
		"%2f":        "%252f.idx",
		"Ƕ00":        "%c7%b600.idx",     // U+01F6 then "00" ...
		"\U0001f600": "%f0%9f%98%80.idx", // ... must differ from U+1F600
	} {
		if got := filepath.Base(Path("/c", dataset)); got != want {
			t.Errorf("Path(%q) = %q, want %q", dataset, got, want)
		}
	}
}

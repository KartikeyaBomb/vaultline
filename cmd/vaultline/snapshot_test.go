package main

import (
	"bytes"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/KartikeyaBomb/vaultline/internal/catalog"
	"github.com/KartikeyaBomb/vaultline/internal/fileindex"
)

func run(t *testing.T, args ...string) string {
	t.Helper()
	cmd := newRootCmd()
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetArgs(append(args, "--log-level", "error"))
	if err := cmd.Execute(); err != nil {
		t.Fatalf("vaultline %s: %v", strings.Join(args, " "), err)
	}
	return out.String()
}

func TestBackupRestoreCLI(t *testing.T) {
	src := t.TempDir()
	if err := os.MkdirAll(filepath.Join(src, "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(src, "sub", "f.txt"), []byte("hello"), 0o644); err != nil {
		t.Fatal(err)
	}
	store := t.TempDir()
	cache := t.TempDir() // never the user's real cache dir

	out := run(t, "backup", "--store", store, "--cache-dir", cache, "--dataset", "docs", src)
	if !strings.Contains(out, "1 files") || !strings.Contains(out, "1 new;") {
		t.Fatalf("backup output: %s", out)
	}
	out = run(t, "backup", "--store", store, "--cache-dir", cache, "--dataset", "docs", src)
	if !strings.Contains(out, "(parent ") || !strings.Contains(out, "0 new chunks") {
		t.Fatalf("second backup should have a parent and store nothing new: %s", out)
	}

	list := run(t, "snapshots", "--store", store)
	if n := strings.Count(list, "docs"); n != 2 {
		t.Fatalf("snapshots lists %d docs snapshots, want 2:\n%s", n, list)
	}
	stats := run(t, "stats", "--store", store)
	if !strings.Contains(stats, "snapshots      2") || !strings.Contains(stats, "dedup ratio") {
		t.Fatalf("stats output:\n%s", stats)
	}

	dest := filepath.Join(t.TempDir(), "out")
	run(t, "restore", "--store", store, "latest", dest)
	b, err := os.ReadFile(filepath.Join(dest, "sub", "f.txt"))
	if err != nil || string(b) != "hello" {
		t.Fatalf("restored file: %q, %v", b, err)
	}
}

// An index left from another store's snapshot must not be trusted.
func TestIndexFromOtherSnapshotIgnored(t *testing.T) {
	src := t.TempDir()
	if err := os.WriteFile(filepath.Join(src, "f"), []byte("v1"), 0o644); err != nil {
		t.Fatal(err)
	}
	cache := t.TempDir()
	storeA, storeB := t.TempDir(), t.TempDir()
	run(t, "backup", "--store", storeA, "--cache-dir", cache, "--dataset", "d", src)
	run(t, "backup", "--store", storeB, "--cache-dir", cache, "--dataset", "d", src)
	// The index now names store B's snapshot. A backup to store A must not
	// use it: store A may lack the chunks it lists.
	a := &app{log: discardLogger()}
	snaps, err := catalog.Open(storeA).List()
	if err != nil || len(snaps) != 1 {
		t.Fatalf("store A: %v, %v", snaps, err)
	}
	if ix := a.loadIndex(fileindex.Path(cache, "d"), snaps[0].ID); ix != nil {
		t.Fatal("index from store B was accepted for store A's snapshot")
	}
	snapsB, _ := catalog.Open(storeB).List()
	if ix := a.loadIndex(fileindex.Path(cache, "d"), snapsB[0].ID); ix == nil {
		t.Fatal("index for store B's snapshot was rejected")
	}
}

func discardLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func TestHumanBytes(t *testing.T) {
	for n, want := range map[int64]string{0: "0 B", 1023: "1023 B", 1024: "1.0 KiB", 1536: "1.5 KiB", 5 << 30: "5.0 GiB"} {
		if got := humanBytes(n); got != want {
			t.Errorf("humanBytes(%d) = %q, want %q", n, got, want)
		}
	}
}

package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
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

	out := run(t, "backup", "--store", store, "--dataset", "docs", src)
	if !strings.Contains(out, "1 files") {
		t.Fatalf("backup output: %s", out)
	}
	out = run(t, "backup", "--store", store, "--dataset", "docs", src)
	if !strings.Contains(out, "(parent ") || !strings.Contains(out, "0 new chunks") {
		t.Fatalf("second backup should have a parent and store nothing new: %s", out)
	}

	list := run(t, "snapshots", "--store", store)
	if n := strings.Count(list, "docs"); n != 2 {
		t.Fatalf("snapshots lists %d docs snapshots, want 2:\n%s", n, list)
	}

	dest := filepath.Join(t.TempDir(), "out")
	run(t, "restore", "--store", store, "latest", dest)
	b, err := os.ReadFile(filepath.Join(dest, "sub", "f.txt"))
	if err != nil || string(b) != "hello" {
		t.Fatalf("restored file: %q, %v", b, err)
	}
}

func TestHumanBytes(t *testing.T) {
	for n, want := range map[int64]string{0: "0 B", 1023: "1023 B", 1024: "1.0 KiB", 1536: "1.5 KiB", 5 << 30: "5.0 GiB"} {
		if got := humanBytes(n); got != want {
			t.Errorf("humanBytes(%d) = %q, want %q", n, got, want)
		}
	}
}

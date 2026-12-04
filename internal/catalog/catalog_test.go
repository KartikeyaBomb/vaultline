package catalog

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/KartikeyaBomb/vaultline/internal/hash"
)

func TestAddListFind(t *testing.T) {
	c := Open(t.TempDir())
	if snaps, err := c.List(); err != nil || len(snaps) != 0 {
		t.Fatalf("empty catalog: %v, %v", snaps, err)
	}
	if _, err := c.Find("latest"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("latest on empty catalog: %v", err)
	}

	a := Snapshot{ID: NewID(), Dataset: "home", Root: hash.Sum([]byte("a")), CreatedAt: time.Now().UTC()}
	b := Snapshot{ID: NewID(), Dataset: "home", Root: hash.Sum([]byte("b")), Parent: a.ID}
	other := Snapshot{ID: NewID(), Dataset: "etc", Root: hash.Sum([]byte("c"))}
	for _, s := range []Snapshot{b, a, other} { // out of order on purpose
		if err := c.Add(s); err != nil {
			t.Fatal(err)
		}
	}
	snaps, err := c.List()
	if err != nil {
		t.Fatal(err)
	}
	if len(snaps) != 3 || snaps[0].ID != a.ID || snaps[2].ID != other.ID {
		t.Fatalf("list not sorted by id: %+v", snaps)
	}
	if snaps[0].Root != a.Root || !snaps[0].CreatedAt.Equal(a.CreatedAt) {
		t.Fatalf("round trip changed record: %+v", snaps[0])
	}

	if got, err := c.Latest("home"); err != nil || got.ID != b.ID {
		t.Fatalf("Latest(home) = %s, %v; want %s", got.ID, err, b.ID)
	}
	if _, err := c.Latest("nope"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Latest(nope): %v", err)
	}
	if got, err := c.Find("latest"); err != nil || got.ID != other.ID {
		t.Fatalf("Find(latest) = %s, %v", got.ID, err)
	}
	if got, err := c.Find(a.ID); err != nil || got.ID != a.ID {
		t.Fatalf("Find(full id): %v", err)
	}
	// ULIDs made in the same millisecond share a long prefix, so use the
	// whole ID minus its last character, lower-cased.
	if got, err := c.Find(strings.ToLower(a.ID[:25])); err != nil || got.ID != a.ID {
		t.Fatalf("Find(prefix): %s, %v", got.ID, err)
	}
	if _, err := c.Find(a.ID[:1]); !errors.Is(err, ErrAmbiguous) {
		t.Fatalf("Find(1-char prefix): %v, want ErrAmbiguous", err)
	}
	if _, err := c.Find("ZZZZ"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Find(missing): %v", err)
	}
	if err := c.Add(a); !errors.Is(err, ErrDuplicate) {
		t.Fatalf("duplicate id: got %v, want ErrDuplicate", err)
	}
}

// Concurrent writers must not lose each other's records.
func TestConcurrentAdd(t *testing.T) {
	dir := t.TempDir()
	const n = 20
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// A separate Catalog per goroutine, like separate processes.
			errs <- Open(dir).Add(Snapshot{ID: NewID(), Dataset: fmt.Sprint(i)})
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	snaps, err := Open(dir).List()
	if err != nil {
		t.Fatal(err)
	}
	if len(snaps) != n {
		t.Fatalf("got %d snapshots, want %d", len(snaps), n)
	}
}

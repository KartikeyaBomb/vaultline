package rpc

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	pb "github.com/KartikeyaBomb/vaultline/gen/vaultline/v1"
	"github.com/KartikeyaBomb/vaultline/internal/catalog"
	"github.com/KartikeyaBomb/vaultline/internal/chunkstore"
	"github.com/KartikeyaBomb/vaultline/internal/client"
	"github.com/KartikeyaBomb/vaultline/internal/hash"
)

var large = flag.Bool("large", false, "run the throughput test with 1 GiB of data")

type testNode struct {
	addr  string
	store *chunkstore.Store
	cat   *catalog.Catalog
	dir   string
	srv   *grpc.Server
}

// startNode runs a node's gRPC server on a free loopback port.
func startNode(t testing.TB) *testNode {
	t.Helper()
	dir := t.TempDir()
	store, err := chunkstore.Open(dir, chunkstore.Options{NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(ServerOptions()...)
	cat := catalog.Open(dir)
	Register(srv, store, cat, slog.New(slog.NewTextHandler(io.Discard, nil)))
	go srv.Serve(lis)
	t.Cleanup(func() {
		srv.Stop()
		store.Close()
	})
	return &testNode{addr: lis.Addr().String(), store: store, cat: cat, dir: dir, srv: srv}
}

func dial(t testing.TB, addr string) *Client {
	t.Helper()
	c, err := Dial(addr, DialOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func randBytes(seed uint64, n int) []byte {
	b := make([]byte, n+8)
	s := seed
	for i := 0; i < n; i += 8 {
		s += 0x9e3779b97f4a7c15
		z := s
		z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
		z = (z ^ (z >> 27)) * 0x94d049bb133111eb
		binary.LittleEndian.PutUint64(b[i:], z^(z>>31))
	}
	return b[:n]
}

func TestChunkCalls(t *testing.T) {
	n := startNode(t)
	c := dial(t, n.addr)
	ctx := context.Background()

	data := randBytes(1, 100_000)
	id := hash.Sum(data)
	if w, err := c.Put(ctx, id, data); err != nil || !w {
		t.Fatalf("first Put = %v, %v; want written", w, err)
	}
	if w, err := c.Put(ctx, id, data); err != nil || w {
		t.Fatalf("second Put = %v, %v; want not written", w, err)
	}
	got, err := c.Get(ctx, id)
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("Get: %v", err)
	}

	missing := hash.Sum([]byte("missing"))
	if _, err := c.Get(ctx, missing); !errors.Is(err, chunkstore.ErrNotFound) {
		t.Fatalf("Get(missing) = %v, want ErrNotFound", err)
	}
	have, err := c.HasChunks(ctx, []hash.ChunkID{id, missing})
	if err != nil || !have[0] || have[1] {
		t.Fatalf("HasChunks = %v, %v", have, err)
	}

	chunks, disk, err := c.StoreUsage(ctx)
	if err != nil || chunks != 1 || disk <= 0 {
		t.Fatalf("StoreUsage = %d, %d, %v", chunks, disk, err)
	}
	if err := c.DeleteChunks(ctx, []hash.ChunkID{id, missing}); err != nil {
		t.Fatal(err)
	}
	if ok, _ := n.store.Has(id); ok {
		t.Fatal("chunk still on the node after DeleteChunks")
	}
}

// HasChunks takes any number of IDs; the client splits them into calls of
// at most MaxBatch.
func TestHasChunksSplitsLargeBatches(t *testing.T) {
	n := startNode(t)
	c := dial(t, n.addr)
	ids := make([]hash.ChunkID, 3*MaxBatch+5)
	for i := range ids {
		ids[i] = hash.Sum([]byte(fmt.Sprint(i)))
	}
	stored := []byte("17")
	if _, err := n.store.Put(hash.Sum(stored), stored); err != nil {
		t.Fatal(err)
	}
	have, err := c.HasChunks(context.Background(), ids)
	if err != nil {
		t.Fatal(err)
	}
	for i, h := range have {
		if h != (i == 17) {
			t.Fatalf("have[%d] = %v", i, h)
		}
	}
	// The server itself refuses oversized batches.
	_, err = rawClient(t, n.addr).HasChunks(context.Background(), &pb.HasChunksRequest{Ids: rawIDs(ids)})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("oversized batch: %v, want InvalidArgument", err)
	}
}

func rawClient(t *testing.T, addr string) pb.ChunkServiceClient {
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return pb.NewChunkServiceClient(conn)
}

// The server checks the hash on every write.
func TestServerRejectsBadChunks(t *testing.T) {
	n := startNode(t)
	raw := rawClient(t, n.addr)
	ctx := context.Background()
	good := []byte("good data")
	id := hash.Sum(good)

	cases := map[string]*pb.PutChunkRequest{
		"hash mismatch": {Id: id[:], Data: []byte("other data")},
		"short id":      {Id: id[:5], Data: good},
		"too large":     {Id: id[:], Data: make([]byte, chunkstore.MaxChunkSize+1)},
	}
	for name, req := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := raw.PutChunk(ctx, req)
			if status.Code(err) != codes.InvalidArgument {
				t.Fatalf("got %v, want InvalidArgument", err)
			}
		})
	}
	if ok, _ := n.store.Has(id); ok {
		t.Fatal("a rejected chunk was stored")
	}

	// Through the client the error comes back as an error, not a panic or a
	// silent success.
	if _, err := dial(t, n.addr).Put(ctx, id, []byte("other data")); err == nil {
		t.Fatal("client Put of mismatched data succeeded")
	}
}

func TestPutBatch(t *testing.T) {
	n := startNode(t)
	c := dial(t, n.addr)
	ctx := context.Background()
	var chunks []client.Chunk
	for i := range 50 {
		d := randBytes(uint64(i), 10_000+i)
		chunks = append(chunks, client.Chunk{ID: hash.Sum(d), Data: d})
	}
	if _, err := c.Put(ctx, chunks[3].ID, chunks[3].Data); err != nil {
		t.Fatal(err)
	}
	written, err := c.PutBatch(ctx, chunks)
	if err != nil {
		t.Fatal(err)
	}
	for i, w := range written {
		if w != (i != 3) {
			t.Fatalf("written[%d] = %v", i, w)
		}
	}

	// One bad chunk fails the whole call.
	bad := append([]client.Chunk{}, chunks[:2]...)
	bad = append(bad, client.Chunk{ID: chunks[0].ID, Data: []byte("not it")})
	if _, err := c.PutBatch(ctx, bad); err == nil {
		t.Fatal("PutBatch with a mismatched chunk succeeded")
	}
}

// A chunk that rots on the node's disk comes back as ErrCorrupt.
func TestCorruptChunkIsDataLoss(t *testing.T) {
	n := startNode(t)
	c := dial(t, n.addr)
	data := randBytes(7, 5000)
	id := hash.Sum(data)
	if _, err := c.Put(context.Background(), id, data); err != nil {
		t.Fatal(err)
	}
	h := id.String()
	p := filepath.Join(n.dir, "chunks", h[0:2], h[2:4], h)
	b, _ := os.ReadFile(p)
	b[len(b)/2] ^= 0xff
	os.WriteFile(p, b, 0o644)
	if _, err := c.Get(context.Background(), id); !errors.Is(err, chunkstore.ErrCorrupt) {
		t.Fatalf("got %v, want ErrCorrupt", err)
	}
}

func TestCancellationAndDeadlines(t *testing.T) {
	n := startNode(t)
	c := dial(t, n.addr)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := c.HasChunks(ctx, []hash.ChunkID{{}}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled call: %v, want context.Canceled", err)
	}

	short, err := Dial(n.addr, DialOptions{CallTimeout: time.Nanosecond})
	if err != nil {
		t.Fatal(err)
	}
	defer short.Close()
	if _, err := short.Get(context.Background(), hash.ChunkID{}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("tiny deadline: %v, want DeadlineExceeded", err)
	}
}

func TestUnreachableNode(t *testing.T) {
	lis, _ := net.Listen("tcp", "127.0.0.1:0")
	addr := lis.Addr().String()
	lis.Close() // nothing listens here now
	c := dial(t, addr)
	_, err := c.HasChunks(context.Background(), []hash.ChunkID{{}})
	if err == nil {
		t.Fatal("call to a closed port succeeded")
	}
	t.Logf("error: %v", err)
}

func TestSnapshotCalls(t *testing.T) {
	n := startNode(t)
	c := dial(t, n.addr)
	ctx := context.Background()

	if _, err := c.LatestSnapshot(ctx, "home"); !errors.Is(err, catalog.ErrNotFound) {
		t.Fatalf("Latest on empty catalog: %v", err)
	}
	created := time.Date(2026, 12, 1, 10, 0, 0, 123, time.UTC)
	a := catalog.Snapshot{ID: catalog.NewID(), Dataset: "home", Root: hash.Sum([]byte("a")), CreatedAt: created, Files: 3, NewBytes: 99, DurationMs: 5}
	b := catalog.Snapshot{ID: catalog.NewID(), Dataset: "etc", Root: hash.Sum([]byte("b")), CreatedAt: created}
	for _, s := range []catalog.Snapshot{a, b} {
		if err := c.AddSnapshot(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.AddSnapshot(ctx, a); !errors.Is(err, catalog.ErrDuplicate) {
		t.Fatalf("duplicate: %v, want ErrDuplicate", err)
	}
	if err := c.AddSnapshot(ctx, catalog.Snapshot{Dataset: "x", Root: a.Root}); err == nil {
		t.Fatal("snapshot without an id accepted")
	}

	got, err := c.FindSnapshot(ctx, a.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got != a {
		t.Fatalf("round trip changed the record:\n got %+v\nwant %+v", got, a)
	}
	if got, err := c.LatestSnapshot(ctx, "home"); err != nil || got.ID != a.ID {
		t.Fatalf("Latest(home) = %s, %v", got.ID, err)
	}
	if all, err := c.ListSnapshots(ctx, ""); err != nil || len(all) != 2 {
		t.Fatalf("List = %d, %v", len(all), err)
	}
	if one, err := c.ListSnapshots(ctx, "etc"); err != nil || len(one) != 1 || one[0].ID != b.ID {
		t.Fatalf("List(etc) = %v, %v", one, err)
	}
	if _, err := c.FindSnapshot(ctx, a.ID[:1]); !errors.Is(err, catalog.ErrAmbiguous) {
		t.Fatalf("ambiguous prefix: %v", err)
	}
	if _, err := c.FindSnapshot(ctx, "ZZZZ"); !errors.Is(err, catalog.ErrNotFound) {
		t.Fatalf("missing: %v", err)
	}
}

// The F5 integration test: back up to a node over gRPC, restore from it,
// and check every file. A second backup with the first as parent sends no
// chunks at all.
func TestBackupRestoreThroughNode(t *testing.T) {
	n := startNode(t)
	c := dial(t, n.addr)
	ctx := context.Background()
	src := t.TempDir()
	makeTree(t, src)

	start := time.Now()
	res, err := client.Backup(ctx, c, src, client.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.AddSnapshot(ctx, catalog.Snapshot{ID: catalog.NewID(), Dataset: "src", Root: res.Root, CreatedAt: start}); err != nil {
		t.Fatal(err)
	}
	snap, err := c.FindSnapshot(ctx, "latest")
	if err != nil {
		t.Fatal(err)
	}

	dest := filepath.Join(t.TempDir(), "out")
	if _, err := client.Restore(ctx, c, snap.Root, dest, client.Options{}); err != nil {
		t.Fatal(err)
	}
	compareTrees(t, src, dest)

	again, err := client.Backup(ctx, c, src, client.Options{Parent: &client.Parent{Root: res.Root, CreatedAt: start, Index: res.Index}})
	if err != nil {
		t.Fatal(err)
	}
	if again.Root != res.Root || again.Stats.NewChunks != 0 || again.Stats.NewTrees != 0 {
		t.Fatalf("second backup: root %s, %d new chunks, %d new trees", again.Root.Short(), again.Stats.NewChunks, again.Stats.NewTrees)
	}
}

// makeTree writes nested directories, an empty file, a multi-chunk file and
// symlinks.
func makeTree(t *testing.T, root string) {
	t.Helper()
	os.MkdirAll(filepath.Join(root, "a", "b"), 0o755)
	os.MkdirAll(filepath.Join(root, "empty"), 0o755)
	files := map[string][]byte{
		"hello.txt":    []byte("hello over grpc\n"),
		"empty_file":   nil,
		"a/big.bin":    randBytes(3, 6<<20),
		"a/b/copy.txt": []byte("hello over grpc\n"),
	}
	for name, data := range files {
		if err := os.WriteFile(filepath.Join(root, name), data, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	os.Symlink("hello.txt", filepath.Join(root, "link"))
	os.Symlink("missing", filepath.Join(root, "a", "dangling"))
}

func compareTrees(t *testing.T, want, got string) {
	t.Helper()
	n := 0
	err := filepath.WalkDir(want, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(want, p)
		if rel == "." {
			return nil
		}
		n++
		wi, _ := os.Lstat(p)
		gi, err := os.Lstat(filepath.Join(got, rel))
		if err != nil {
			t.Errorf("%s: missing: %v", rel, err)
			return nil
		}
		if wi.Mode() != gi.Mode() || !wi.ModTime().Equal(gi.ModTime()) {
			t.Errorf("%s: mode/mtime %v %v, want %v %v", rel, gi.Mode(), gi.ModTime(), wi.Mode(), wi.ModTime())
		}
		switch {
		case wi.Mode()&fs.ModeSymlink != 0:
			a, _ := os.Readlink(p)
			b, _ := os.Readlink(filepath.Join(got, rel))
			if a != b {
				t.Errorf("%s: link %q, want %q", rel, b, a)
			}
		case wi.Mode().IsRegular():
			if fileSum(t, p) != fileSum(t, filepath.Join(got, rel)) {
				t.Errorf("%s: contents differ", rel)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	m := 0
	filepath.WalkDir(got, func(string, fs.DirEntry, error) error { m++; return nil })
	if m-1 != n {
		t.Errorf("restore has %d entries, source %d", m-1, n)
	}
}

func fileSum(t *testing.T, p string) [32]byte {
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	return sha256.Sum256(b)
}

// TestThroughput reports backup and restore MB/s through a node on loopback,
// next to the same work against a local store. Run with -large -v.
func TestThroughput(t *testing.T) {
	if !*large {
		t.Skip("needs -large")
	}
	src := t.TempDir()
	for i := range 16 {
		if err := os.WriteFile(filepath.Join(src, fmt.Sprintf("f%02d", i)), randBytes(uint64(i), 64<<20), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	const total = 16 * 64 << 20
	ctx := context.Background()
	measure := func(name string, store client.ChunkStore) {
		start := time.Now()
		res, err := client.Backup(ctx, store, src, client.Options{})
		if err != nil {
			t.Fatal(err)
		}
		b := time.Since(start)
		start = time.Now()
		if _, err := client.Restore(ctx, store, res.Root, filepath.Join(t.TempDir(), "out"), client.Options{}); err != nil {
			t.Fatal(err)
		}
		r := time.Since(start)
		mb := float64(total) / (1 << 20)
		t.Logf("%-6s backup %6.0f MiB/s (%s)   restore %6.0f MiB/s (%s)", name, mb/b.Seconds(), b.Round(time.Millisecond), mb/r.Seconds(), r.Round(time.Millisecond))
	}
	// Every run gets a fresh, empty store, and the modes alternate so neither
	// gets an unfair warm-up. Stores skip fsync in both modes.
	for range 3 {
		measure("grpc", dial(t, startNode(t).addr))
		local, err := chunkstore.Open(t.TempDir(), chunkstore.Options{NoSync: true})
		if err != nil {
			t.Fatal(err)
		}
		measure("local", client.Local(local))
		local.Close()
	}
}

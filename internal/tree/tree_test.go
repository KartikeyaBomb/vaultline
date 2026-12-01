package tree

import (
	"bytes"
	"errors"
	"testing"

	"google.golang.org/protobuf/proto"

	pb "github.com/KartikeyaBomb/vaultline/gen/vaultline/v1"
	"github.com/KartikeyaBomb/vaultline/internal/hash"
)

func id(b byte) []byte { return bytes.Repeat([]byte{b}, hash.Size) }

func sample() *pb.TreeNode {
	return &pb.TreeNode{Entries: []*pb.Entry{
		{Name: []byte("zeta"), Type: pb.EntryType_ENTRY_TYPE_SYMLINK, MtimeNs: 3, SymlinkTarget: []byte("../alpha")},
		{Name: []byte("alpha"), Type: pb.EntryType_ENTRY_TYPE_FILE, Mode: 0o644, Size: 300, MtimeNs: 1,
			Chunks: []*pb.ChunkRef{{Id: id(1), Size: 100}, {Id: id(2), Size: 200}}},
		{Name: []byte("empty"), Type: pb.EntryType_ENTRY_TYPE_FILE, Mode: 0o600, MtimeNs: 2},
		{Name: []byte("sub"), Type: pb.EntryType_ENTRY_TYPE_DIR, Mode: 0o755, MtimeNs: 4, Subtree: id(3)},
	}}
}

func TestEncodeSortsAndRoundTrips(t *testing.T) {
	data, cid, err := Encode(sample())
	if err != nil {
		t.Fatal(err)
	}
	if cid != hash.Sum(data) {
		t.Fatal("ID is not the hash of the encoding")
	}
	n, err := Decode(data)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range n.Entries {
		names = append(names, string(e.Name))
	}
	if got := names; len(got) != 4 || got[0] != "alpha" || got[3] != "zeta" {
		t.Fatalf("entries not sorted: %v", got)
	}
}

// The same entries in any input order give the same bytes.
func TestEncodeOrderIndependent(t *testing.T) {
	a, b := sample(), sample()
	b.Entries[0], b.Entries[3] = b.Entries[3], b.Entries[0]
	_, ida, err := Encode(a)
	if err != nil {
		t.Fatal(err)
	}
	_, idb, err := Encode(b)
	if err != nil {
		t.Fatal(err)
	}
	if ida != idb {
		t.Fatal("entry order changed the tree ID")
	}
}

// The encoding is part of the storage format: if it changes, every tree ID
// changes and unchanged directories stop deduplicating against old snapshots.
func TestGoldenEncoding(t *testing.T) {
	_, cid, err := Encode(sample())
	if err != nil {
		t.Fatal(err)
	}
	const want = "020a0c2fba7ee8d14ed731108bab73cce0eed7bcf30ab34fc9effaa17735fa53"
	if cid.String() != want {
		t.Fatalf("tree ID %s, want %s", cid, want)
	}
}

func TestNonUTF8Name(t *testing.T) {
	n := &pb.TreeNode{Entries: []*pb.Entry{
		{Name: []byte{0xff, 0xfe, 'x'}, Type: pb.EntryType_ENTRY_TYPE_FILE, Mode: 0o644},
	}}
	data, _, err := Encode(n)
	if err != nil {
		t.Fatal(err)
	}
	got, err := Decode(data)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got.Entries[0].Name, []byte{0xff, 0xfe, 'x'}) {
		t.Fatalf("name changed: %q", got.Entries[0].Name)
	}
}

func TestInvalid(t *testing.T) {
	file := func(name string) *pb.Entry {
		return &pb.Entry{Name: []byte(name), Type: pb.EntryType_ENTRY_TYPE_FILE}
	}
	cases := map[string][]*pb.Entry{
		"empty name":     {file("")},
		"dot":            {file(".")},
		"dotdot":         {file("..")},
		"slash":          {file("a/b")},
		"nul":            {file("a\x00b")},
		"duplicate":      {file("a"), file("a")},
		"unknown type":   {{Name: []byte("a")}},
		"mode bits":      {{Name: []byte("a"), Type: pb.EntryType_ENTRY_TYPE_FILE, Mode: 0o170000}},
		"size mismatch":  {{Name: []byte("a"), Type: pb.EntryType_ENTRY_TYPE_FILE, Size: 5, Chunks: []*pb.ChunkRef{{Id: id(1), Size: 4}}}},
		"short chunk id": {{Name: []byte("a"), Type: pb.EntryType_ENTRY_TYPE_FILE, Size: 4, Chunks: []*pb.ChunkRef{{Id: []byte{1}, Size: 4}}}},
		"zero chunk":     {{Name: []byte("a"), Type: pb.EntryType_ENTRY_TYPE_FILE, Chunks: []*pb.ChunkRef{{Id: id(1)}}}},
		"dir no subtree": {{Name: []byte("a"), Type: pb.EntryType_ENTRY_TYPE_DIR}},
		"dir with size":  {{Name: []byte("a"), Type: pb.EntryType_ENTRY_TYPE_DIR, Subtree: id(1), Size: 1}},
		"symlink empty":  {{Name: []byte("a"), Type: pb.EntryType_ENTRY_TYPE_SYMLINK}},
		"symlink mode":   {{Name: []byte("a"), Type: pb.EntryType_ENTRY_TYPE_SYMLINK, SymlinkTarget: []byte("x"), Mode: 0o777}},
	}
	for name, entries := range cases {
		t.Run(name, func(t *testing.T) {
			if _, _, err := Encode(&pb.TreeNode{Entries: entries}); !errors.Is(err, ErrInvalid) {
				t.Fatalf("Encode: got %v, want ErrInvalid", err)
			}
		})
	}
}

// Decode must reject unsorted input even though Encode would have sorted it.
func TestDecodeRejectsUnsorted(t *testing.T) {
	n := &pb.TreeNode{Entries: []*pb.Entry{
		{Name: []byte("b"), Type: pb.EntryType_ENTRY_TYPE_FILE},
		{Name: []byte("a"), Type: pb.EntryType_ENTRY_TYPE_FILE},
	}}
	data, err := proto.Marshal(n) // no sorting or validation
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Decode(data); !errors.Is(err, ErrInvalid) {
		t.Fatalf("got %v, want ErrInvalid", err)
	}
	if _, err := Decode([]byte{0xff, 0xff}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("garbage: got %v, want ErrInvalid", err)
	}
}

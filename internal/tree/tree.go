// Package tree encodes and decodes directory tree nodes.
//
// A tree node lists one directory's entries. It is serialized with protobuf
// (vaultline.v1.TreeNode) and stored as an ordinary chunk, so its ID is the
// BLAKE3 hash of its encoded bytes. Encode sorts entries by name, so the same
// directory always produces the same bytes and the same ID.
//
// Decode checks everything restore relies on for safety: names are single
// path components, there are no duplicates, and each entry has exactly the
// fields its type needs. A corrupt or hostile tree can't make restore write
// outside its destination.
package tree

import (
	"bytes"
	"errors"
	"fmt"
	"slices"

	"google.golang.org/protobuf/proto"

	pb "github.com/KartikeyaBomb/vaultline/gen/vaultline/v1"
	"github.com/KartikeyaBomb/vaultline/internal/chunkstore"
	"github.com/KartikeyaBomb/vaultline/internal/hash"
)

// ErrInvalid is returned for a tree node that breaks the format's rules.
var ErrInvalid = errors.New("tree: invalid node")

// maxModeBits is the set of mode bits an entry may carry (07777).
const maxModeBits = 0o7777

// Encode sorts n's entries by name, validates n, and returns its encoding and
// chunk ID. It modifies n's entry order.
func Encode(n *pb.TreeNode) ([]byte, hash.ChunkID, error) {
	slices.SortFunc(n.Entries, func(a, b *pb.Entry) int { return bytes.Compare(a.Name, b.Name) })
	if err := Validate(n); err != nil {
		return nil, hash.ChunkID{}, err
	}
	// Go's protobuf encoder writes fields in field-number order and this
	// message has no maps, so the output is deterministic. TestGoldenEncoding
	// pins it in case a library upgrade ever changes that.
	data, err := proto.MarshalOptions{Deterministic: true}.Marshal(n)
	if err != nil {
		return nil, hash.ChunkID{}, fmt.Errorf("tree: encode: %w", err)
	}
	if len(data) > chunkstore.MaxChunkSize {
		return nil, hash.ChunkID{}, fmt.Errorf("tree: directory node is %d bytes, over the %d-byte chunk limit", len(data), chunkstore.MaxChunkSize)
	}
	return data, hash.Sum(data), nil
}

// Decode parses and validates an encoded tree node.
func Decode(data []byte) (*pb.TreeNode, error) {
	n := &pb.TreeNode{}
	if err := proto.Unmarshal(data, n); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	if err := Validate(n); err != nil {
		return nil, err
	}
	return n, nil
}

// Validate checks that n's entries are sorted, unique and well formed.
func Validate(n *pb.TreeNode) error {
	for i, e := range n.Entries {
		if err := validName(e.Name); err != nil {
			return err
		}
		if i > 0 && bytes.Compare(n.Entries[i-1].Name, e.Name) >= 0 {
			return fmt.Errorf("%w: entries not sorted or duplicated at %q", ErrInvalid, e.Name)
		}
		if err := validEntry(e); err != nil {
			return fmt.Errorf("%w: entry %q: %v", ErrInvalid, e.Name, err)
		}
	}
	return nil
}

func validName(name []byte) error {
	switch {
	case len(name) == 0:
		return fmt.Errorf("%w: empty name", ErrInvalid)
	case string(name) == "." || string(name) == "..":
		return fmt.Errorf("%w: name %q", ErrInvalid, name)
	case bytes.IndexByte(name, '/') >= 0 || bytes.IndexByte(name, 0) >= 0:
		return fmt.Errorf("%w: name %q contains '/' or NUL", ErrInvalid, name)
	}
	return nil
}

func validEntry(e *pb.Entry) error {
	if e.Mode&^maxModeBits != 0 {
		return fmt.Errorf("mode %o has bits outside 07777", e.Mode)
	}
	switch e.Type {
	case pb.EntryType_ENTRY_TYPE_FILE:
		if len(e.Subtree) != 0 || len(e.SymlinkTarget) != 0 {
			return errors.New("file has a subtree or symlink target")
		}
		var total uint64
		for _, c := range e.Chunks {
			if len(c.Id) != hash.Size {
				return fmt.Errorf("chunk id is %d bytes, want %d", len(c.Id), hash.Size)
			}
			if c.Size == 0 || c.Size > chunkstore.MaxChunkSize {
				return fmt.Errorf("chunk size %d out of range", c.Size)
			}
			total += uint64(c.Size)
		}
		if total != e.Size {
			return fmt.Errorf("chunk sizes add up to %d, file size is %d", total, e.Size)
		}
	case pb.EntryType_ENTRY_TYPE_DIR:
		if len(e.Subtree) != hash.Size {
			return fmt.Errorf("subtree id is %d bytes, want %d", len(e.Subtree), hash.Size)
		}
		if len(e.Chunks) != 0 || len(e.SymlinkTarget) != 0 || e.Size != 0 {
			return errors.New("directory has chunks, a size or a symlink target")
		}
	case pb.EntryType_ENTRY_TYPE_SYMLINK:
		if len(e.SymlinkTarget) == 0 {
			return errors.New("symlink has no target")
		}
		if len(e.Chunks) != 0 || len(e.Subtree) != 0 || e.Size != 0 || e.Mode != 0 {
			return errors.New("symlink has chunks, a subtree, a size or a mode")
		}
	default:
		return fmt.Errorf("unknown type %v", e.Type)
	}
	return nil
}

// ChunkID converts a 32-byte ID from a tree entry. Callers must have
// validated the node, which guarantees the length.
func ChunkID(b []byte) hash.ChunkID {
	return hash.ChunkID(b)
}

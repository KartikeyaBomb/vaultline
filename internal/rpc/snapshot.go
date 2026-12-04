package rpc

import (
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/KartikeyaBomb/vaultline/gen/vaultline/v1"
	"github.com/KartikeyaBomb/vaultline/internal/catalog"
	"github.com/KartikeyaBomb/vaultline/internal/hash"
)

func toProto(s catalog.Snapshot) *pb.Snapshot {
	return &pb.Snapshot{
		Id:             s.ID,
		Dataset:        s.Dataset,
		Root:           s.Root[:],
		Parent:         s.Parent,
		Source:         s.Source,
		CreatedAt:      timestamppb.New(s.CreatedAt),
		Files:          s.Files,
		Dirs:           s.Dirs,
		Symlinks:       s.Symlinks,
		LogicalBytes:   s.LogicalBytes,
		FilesUnchanged: s.FilesUnchanged,
		FilesChanged:   s.FilesChanged,
		FilesNew:       s.FilesNew,
		BytesRead:      s.BytesRead,
		NewChunks:      s.NewChunks,
		NewBytes:       s.NewBytes,
		NewTrees:       s.NewTrees,
		NewTreeBytes:   s.NewTreeBytes,
		DurationMs:     s.DurationMs,
	}
}

func fromProto(p *pb.Snapshot) (catalog.Snapshot, error) {
	if len(p.Root) != hash.Size {
		return catalog.Snapshot{}, status.Errorf(codes.InvalidArgument, "snapshot root is %d bytes, want %d", len(p.Root), hash.Size)
	}
	return catalog.Snapshot{
		ID:             p.Id,
		Dataset:        p.Dataset,
		Root:           hash.ChunkID(p.Root),
		Parent:         p.Parent,
		Source:         p.Source,
		CreatedAt:      p.CreatedAt.AsTime(),
		Files:          p.Files,
		Dirs:           p.Dirs,
		Symlinks:       p.Symlinks,
		LogicalBytes:   p.LogicalBytes,
		FilesUnchanged: p.FilesUnchanged,
		FilesChanged:   p.FilesChanged,
		FilesNew:       p.FilesNew,
		BytesRead:      p.BytesRead,
		NewChunks:      p.NewChunks,
		NewBytes:       p.NewBytes,
		NewTrees:       p.NewTrees,
		NewTreeBytes:   p.NewTreeBytes,
		DurationMs:     p.DurationMs,
	}, nil
}

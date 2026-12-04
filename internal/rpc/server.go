package rpc

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/KartikeyaBomb/vaultline/gen/vaultline/v1"
	"github.com/KartikeyaBomb/vaultline/internal/catalog"
	"github.com/KartikeyaBomb/vaultline/internal/chunkstore"
	"github.com/KartikeyaBomb/vaultline/internal/hash"
)

// ServerOptions are the gRPC options a node's server needs, such as the
// message size limit.
func ServerOptions() []grpc.ServerOption {
	return []grpc.ServerOption{
		grpc.MaxRecvMsgSize(MaxMsgSize),
		grpc.MaxSendMsgSize(MaxMsgSize),
	}
}

// Register adds the chunk and snapshot services, backed by store and cat, to
// s.
func Register(s *grpc.Server, store *chunkstore.Store, cat *catalog.Catalog, log *slog.Logger) {
	pb.RegisterChunkServiceServer(s, &chunkServer{store: store, log: log})
	pb.RegisterSnapshotServiceServer(s, &snapshotServer{cat: cat, log: log})
}

type chunkServer struct {
	pb.UnimplementedChunkServiceServer
	store *chunkstore.Store
	log   *slog.Logger
}

// PutChunk stores one chunk. chunkstore.Put verifies the hash, so data that
// doesn't match its ID is rejected with INVALID_ARGUMENT.
func (s *chunkServer) PutChunk(ctx context.Context, req *pb.PutChunkRequest) (*pb.PutChunkResponse, error) {
	written, err := s.put(ctx, req.Id, req.Data)
	if err != nil {
		return nil, err
	}
	return &pb.PutChunkResponse{Written: written}, nil
}

func (s *chunkServer) PutChunks(stream grpc.ClientStreamingServer[pb.PutChunksRequest, pb.PutChunksResponse]) error {
	resp := &pb.PutChunksResponse{}
	for {
		req, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return stream.SendAndClose(resp)
		}
		if err != nil {
			return err
		}
		written, err := s.put(stream.Context(), req.Id, req.Data)
		if err != nil {
			return err
		}
		resp.Written = append(resp.Written, written)
	}
}

func (s *chunkServer) put(ctx context.Context, rawID, data []byte) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, toStatus(err)
	}
	id, err := chunkID(rawID)
	if err != nil {
		return false, err
	}
	written, err := s.store.Put(id, data)
	if err != nil {
		s.logErr("put chunk", id, err)
		return false, toStatus(err)
	}
	return written, nil
}

func (s *chunkServer) GetChunk(ctx context.Context, req *pb.GetChunkRequest) (*pb.GetChunkResponse, error) {
	id, err := chunkID(req.Id)
	if err != nil {
		return nil, err
	}
	data, err := s.store.Get(id)
	if err != nil {
		s.logErr("get chunk", id, err)
		return nil, toStatus(err)
	}
	return &pb.GetChunkResponse{Data: data}, nil
}

func (s *chunkServer) HasChunks(ctx context.Context, req *pb.HasChunksRequest) (*pb.HasChunksResponse, error) {
	ids, err := chunkIDs(req.Ids)
	if err != nil {
		return nil, err
	}
	have, err := s.store.HasChunks(ids)
	if err != nil {
		return nil, toStatus(err)
	}
	return &pb.HasChunksResponse{Have: have}, nil
}

func (s *chunkServer) DeleteChunks(ctx context.Context, req *pb.DeleteChunksRequest) (*pb.DeleteChunksResponse, error) {
	ids, err := chunkIDs(req.Ids)
	if err != nil {
		return nil, err
	}
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return nil, toStatus(err)
		}
		if err := s.store.Delete(id); err != nil {
			return nil, toStatus(err)
		}
	}
	return &pb.DeleteChunksResponse{}, nil
}

func (s *chunkServer) GetStoreUsage(ctx context.Context, _ *pb.GetStoreUsageRequest) (*pb.GetStoreUsageResponse, error) {
	n, disk, err := s.store.Usage()
	if err != nil {
		return nil, toStatus(err)
	}
	return &pb.GetStoreUsageResponse{Chunks: n, DiskBytes: disk}, nil
}

// logErr logs errors worth an operator's attention. A missing chunk is a
// normal answer, not a fault.
func (s *chunkServer) logErr(op string, id hash.ChunkID, err error) {
	switch {
	case errors.Is(err, chunkstore.ErrNotFound), errors.Is(err, chunkstore.ErrHashMismatch):
	case errors.Is(err, chunkstore.ErrCorrupt):
		s.log.Error("corrupt chunk on disk", "op", op, "chunk", id.Short(), "err", err)
	default:
		s.log.Warn(op+" failed", "chunk", id.Short(), "err", err)
	}
}

func chunkIDs(raw [][]byte) ([]hash.ChunkID, error) {
	if len(raw) > MaxBatch {
		return nil, status.Errorf(codes.InvalidArgument, "%d ids in one call, max %d", len(raw), MaxBatch)
	}
	ids := make([]hash.ChunkID, len(raw))
	for i, b := range raw {
		id, err := chunkID(b)
		if err != nil {
			return nil, err
		}
		ids[i] = id
	}
	return ids, nil
}

type snapshotServer struct {
	pb.UnimplementedSnapshotServiceServer
	cat *catalog.Catalog
	log *slog.Logger
}

func (s *snapshotServer) CommitSnapshot(ctx context.Context, req *pb.CommitSnapshotRequest) (*pb.CommitSnapshotResponse, error) {
	if req.Snapshot == nil {
		return nil, status.Error(codes.InvalidArgument, "no snapshot")
	}
	snap, err := fromProto(req.Snapshot)
	if err != nil {
		return nil, err
	}
	if snap.ID == "" || snap.Dataset == "" || strings.EqualFold(snap.ID, "latest") {
		return nil, status.Error(codes.InvalidArgument, "snapshot needs an id and a dataset")
	}
	if err := s.cat.Add(snap); err != nil {
		return nil, toStatus(err)
	}
	s.log.Info("snapshot committed", "id", snap.ID, "dataset", snap.Dataset, "files", snap.Files, "new_bytes", snap.NewBytes)
	return &pb.CommitSnapshotResponse{}, nil
}

func (s *snapshotServer) ListSnapshots(ctx context.Context, req *pb.ListSnapshotsRequest) (*pb.ListSnapshotsResponse, error) {
	snaps, err := s.cat.List()
	if err != nil {
		return nil, toStatus(err)
	}
	resp := &pb.ListSnapshotsResponse{}
	for _, sn := range snaps {
		if req.Dataset == "" || sn.Dataset == req.Dataset {
			resp.Snapshots = append(resp.Snapshots, toProto(sn))
		}
	}
	return resp, nil
}

func (s *snapshotServer) FindSnapshot(ctx context.Context, req *pb.FindSnapshotRequest) (*pb.FindSnapshotResponse, error) {
	sn, err := s.cat.Find(req.Ref)
	if err != nil {
		return nil, toStatus(err)
	}
	return &pb.FindSnapshotResponse{Snapshot: toProto(sn)}, nil
}

func (s *snapshotServer) LatestSnapshot(ctx context.Context, req *pb.LatestSnapshotRequest) (*pb.LatestSnapshotResponse, error) {
	sn, err := s.cat.Latest(req.Dataset)
	if err != nil {
		return nil, toStatus(err)
	}
	return &pb.LatestSnapshotResponse{Snapshot: toProto(sn)}, nil
}

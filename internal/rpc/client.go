package rpc

import (
	"context"
	"fmt"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/KartikeyaBomb/vaultline/gen/vaultline/v1"
	"github.com/KartikeyaBomb/vaultline/internal/catalog"
	"github.com/KartikeyaBomb/vaultline/internal/chunkstore"
	"github.com/KartikeyaBomb/vaultline/internal/client"
	"github.com/KartikeyaBomb/vaultline/internal/hash"
)

// DefaultCallTimeout bounds each call, including a whole PutChunks stream
// (at most 4 MiB from the backup client).
const DefaultCallTimeout = time.Minute

// DialOptions configures a Client. The zero value uses defaults.
type DialOptions struct {
	// CallTimeout is the deadline for each call. Zero means
	// DefaultCallTimeout.
	CallTimeout time.Duration
}

// Client talks to one node. It implements client.ChunkStore and
// client.BatchPutter, so backup and restore work against it unchanged, and
// it carries the snapshot catalog calls. It is safe for concurrent use.
//
// Connections are plaintext: run nodes on a trusted network or loopback
// until mutual TLS is added.
type Client struct {
	conn    *grpc.ClientConn
	chunks  pb.ChunkServiceClient
	snaps   pb.SnapshotServiceClient
	timeout time.Duration
}

var (
	_ client.ChunkStore  = (*Client)(nil)
	_ client.BatchPutter = (*Client)(nil)
)

// Dial returns a client for the node at addr (host:port). It does not
// connect until the first call, so an unreachable node is reported then.
func Dial(addr string, o DialOptions) (*Client, error) {
	if o.CallTimeout <= 0 {
		o.CallTimeout = DefaultCallTimeout
	}
	conn, err := grpc.NewClient(addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(MaxMsgSize), grpc.MaxCallSendMsgSize(MaxMsgSize)),
	)
	if err != nil {
		return nil, fmt.Errorf("rpc: dial %s: %w", addr, err)
	}
	return &Client{
		conn:    conn,
		chunks:  pb.NewChunkServiceClient(conn),
		snaps:   pb.NewSnapshotServiceClient(conn),
		timeout: o.CallTimeout,
	}, nil
}

// Close closes the connection.
func (c *Client) Close() error { return c.conn.Close() }

func (c *Client) call(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, c.timeout)
}

// Put stores one chunk.
func (c *Client) Put(ctx context.Context, id hash.ChunkID, data []byte) (bool, error) {
	ctx, cancel := c.call(ctx)
	defer cancel()
	resp, err := c.chunks.PutChunk(ctx, &pb.PutChunkRequest{Id: id[:], Data: data})
	if err != nil {
		return false, chunkErr(err)
	}
	return resp.Written, nil
}

// PutBatch streams chunks to the node in one PutChunks call.
func (c *Client) PutBatch(ctx context.Context, chunks []client.Chunk) ([]bool, error) {
	ctx, cancel := c.call(ctx)
	defer cancel()
	stream, err := c.chunks.PutChunks(ctx)
	if err != nil {
		return nil, chunkErr(err)
	}
	for _, ch := range chunks {
		if err := stream.Send(&pb.PutChunksRequest{Id: ch.ID[:], Data: ch.Data}); err != nil {
			// The server ended the stream; CloseAndRecv returns its reason.
			break
		}
	}
	resp, err := stream.CloseAndRecv()
	if err != nil {
		return nil, chunkErr(err)
	}
	if len(resp.Written) != len(chunks) {
		return nil, fmt.Errorf("rpc: PutChunks acknowledged %d of %d chunks", len(resp.Written), len(chunks))
	}
	return resp.Written, nil
}

// Get fetches a chunk and verifies its hash, so corruption anywhere between
// the node's disk and here is caught.
func (c *Client) Get(ctx context.Context, id hash.ChunkID) ([]byte, error) {
	ctx, cancel := c.call(ctx)
	defer cancel()
	resp, err := c.chunks.GetChunk(ctx, &pb.GetChunkRequest{Id: id[:]})
	if err != nil {
		return nil, chunkErr(err)
	}
	if got := hash.Sum(resp.Data); got != id {
		return nil, fmt.Errorf("%w: %s: node sent data that hashes to %s", chunkstore.ErrCorrupt, id.Short(), got.Short())
	}
	return resp.Data, nil
}

// HasChunks checks any number of IDs, MaxBatch per call.
func (c *Client) HasChunks(ctx context.Context, ids []hash.ChunkID) ([]bool, error) {
	have := make([]bool, 0, len(ids))
	for start := 0; start < len(ids); start += MaxBatch {
		part := ids[start:min(start+MaxBatch, len(ids))]
		resp, err := c.hasChunks(ctx, part)
		if err != nil {
			return nil, err
		}
		have = append(have, resp...)
	}
	return have, nil
}

func (c *Client) hasChunks(ctx context.Context, ids []hash.ChunkID) ([]bool, error) {
	ctx, cancel := c.call(ctx)
	defer cancel()
	resp, err := c.chunks.HasChunks(ctx, &pb.HasChunksRequest{Ids: rawIDs(ids)})
	if err != nil {
		return nil, chunkErr(err)
	}
	if len(resp.Have) != len(ids) {
		return nil, fmt.Errorf("rpc: HasChunks answered %d of %d ids", len(resp.Have), len(ids))
	}
	return resp.Have, nil
}

// DeleteChunks removes chunks from the node, MaxBatch per call.
func (c *Client) DeleteChunks(ctx context.Context, ids []hash.ChunkID) error {
	for start := 0; start < len(ids); start += MaxBatch {
		part := ids[start:min(start+MaxBatch, len(ids))]
		cctx, cancel := c.call(ctx)
		_, err := c.chunks.DeleteChunks(cctx, &pb.DeleteChunksRequest{Ids: rawIDs(part)})
		cancel()
		if err != nil {
			return chunkErr(err)
		}
	}
	return nil
}

// StoreUsage returns the node's chunk count and compressed size on disk.
func (c *Client) StoreUsage(ctx context.Context) (chunks, diskBytes int64, err error) {
	ctx, cancel := c.call(ctx)
	defer cancel()
	resp, err := c.chunks.GetStoreUsage(ctx, &pb.GetStoreUsageRequest{})
	if err != nil {
		return 0, 0, chunkErr(err)
	}
	return resp.Chunks, resp.DiskBytes, nil
}

func rawIDs(ids []hash.ChunkID) [][]byte {
	raw := make([][]byte, len(ids))
	for i := range ids {
		raw[i] = ids[i][:]
	}
	return raw
}

// AddSnapshot records a snapshot in the node's catalog.
func (c *Client) AddSnapshot(ctx context.Context, s catalog.Snapshot) error {
	ctx, cancel := c.call(ctx)
	defer cancel()
	_, err := c.snaps.CommitSnapshot(ctx, &pb.CommitSnapshotRequest{Snapshot: toProto(s)})
	return snapErr(err)
}

// ListSnapshots returns the node's snapshots, oldest first. An empty dataset
// lists all of them.
func (c *Client) ListSnapshots(ctx context.Context, dataset string) ([]catalog.Snapshot, error) {
	ctx, cancel := c.call(ctx)
	defer cancel()
	resp, err := c.snaps.ListSnapshots(ctx, &pb.ListSnapshotsRequest{Dataset: dataset})
	if err != nil {
		return nil, snapErr(err)
	}
	out := make([]catalog.Snapshot, 0, len(resp.Snapshots))
	for _, p := range resp.Snapshots {
		s, err := fromProto(p)
		if err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, nil
}

// FindSnapshot resolves an ID, a unique ID prefix, or "latest".
func (c *Client) FindSnapshot(ctx context.Context, ref string) (catalog.Snapshot, error) {
	ctx, cancel := c.call(ctx)
	defer cancel()
	resp, err := c.snaps.FindSnapshot(ctx, &pb.FindSnapshotRequest{Ref: ref})
	if err != nil {
		return catalog.Snapshot{}, snapErr(err)
	}
	return fromProto(resp.Snapshot)
}

// LatestSnapshot returns a dataset's newest snapshot, or an error wrapping
// catalog.ErrNotFound.
func (c *Client) LatestSnapshot(ctx context.Context, dataset string) (catalog.Snapshot, error) {
	ctx, cancel := c.call(ctx)
	defer cancel()
	resp, err := c.snaps.LatestSnapshot(ctx, &pb.LatestSnapshotRequest{Dataset: dataset})
	if err != nil {
		return catalog.Snapshot{}, snapErr(err)
	}
	return fromProto(resp.Snapshot)
}

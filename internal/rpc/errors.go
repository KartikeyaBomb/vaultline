// Package rpc serves a node's chunk store and snapshot catalog over gRPC,
// and provides the client the CLI uses to reach them.
package rpc

import (
	"context"
	"errors"
	"fmt"
	"syscall"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/KartikeyaBomb/vaultline/internal/catalog"
	"github.com/KartikeyaBomb/vaultline/internal/chunkstore"
	"github.com/KartikeyaBomb/vaultline/internal/hash"
)

// MaxMsgSize bounds every gRPC message. The largest is a single chunk of up
// to chunkstore.MaxChunkSize plus a little framing.
const MaxMsgSize = chunkstore.MaxChunkSize + 1<<20

// MaxBatch is the most chunk IDs a HasChunks or DeleteChunks call may carry.
const MaxBatch = 4096

// toStatus converts a server-side error to a gRPC status, so the client can
// turn it back into the matching sentinel error.
func toStatus(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	code := codes.Internal
	switch {
	case errors.Is(err, chunkstore.ErrNotFound), errors.Is(err, catalog.ErrNotFound):
		code = codes.NotFound
	case errors.Is(err, chunkstore.ErrCorrupt):
		code = codes.DataLoss
	case errors.Is(err, chunkstore.ErrHashMismatch), errors.Is(err, chunkstore.ErrTooLarge):
		code = codes.InvalidArgument
	case errors.Is(err, catalog.ErrAmbiguous):
		code = codes.FailedPrecondition
	case errors.Is(err, catalog.ErrDuplicate):
		code = codes.AlreadyExists
	case errors.Is(err, syscall.ENOSPC):
		code = codes.ResourceExhausted // disk full: the client should try another node (F7)
	case errors.Is(err, context.Canceled):
		code = codes.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		code = codes.DeadlineExceeded
	}
	return status.Error(code, err.Error())
}

// chunkErr converts a status from a ChunkService call back into the
// chunkstore and context sentinel errors, so callers can use errors.Is the
// same way for a local and a remote store.
func chunkErr(err error) error {
	return fromStatus(err, chunkstore.ErrNotFound)
}

// snapErr does the same for SnapshotService calls.
func snapErr(err error) error {
	return fromStatus(err, catalog.ErrNotFound)
}

func fromStatus(err, notFound error) error {
	if err == nil {
		return nil
	}
	st, ok := status.FromError(err)
	if !ok {
		return err
	}
	var sentinel error
	switch st.Code() {
	case codes.NotFound:
		sentinel = notFound
	case codes.DataLoss:
		sentinel = chunkstore.ErrCorrupt
	case codes.FailedPrecondition:
		sentinel = catalog.ErrAmbiguous
	case codes.AlreadyExists:
		sentinel = catalog.ErrDuplicate
	case codes.Canceled:
		sentinel = context.Canceled
	case codes.DeadlineExceeded:
		sentinel = context.DeadlineExceeded
	case codes.Unavailable:
		return fmt.Errorf("node unreachable: %s", st.Message())
	default:
		return fmt.Errorf("node: %s: %s", st.Code(), st.Message())
	}
	return fmt.Errorf("%w (node: %s)", sentinel, st.Message())
}

// chunkID checks that b is a 32-byte chunk ID.
func chunkID(b []byte) (hash.ChunkID, error) {
	if len(b) != hash.Size {
		return hash.ChunkID{}, status.Errorf(codes.InvalidArgument, "chunk id is %d bytes, want %d", len(b), hash.Size)
	}
	return hash.ChunkID(b), nil
}

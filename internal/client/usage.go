package client

import (
	"context"
	"fmt"

	pb "github.com/KartikeyaBomb/vaultline/gen/vaultline/v1"
	"github.com/KartikeyaBomb/vaultline/internal/hash"
	"github.com/KartikeyaBomb/vaultline/internal/tree"
)

// Usage summarizes how much data a set of snapshots holds and how much space
// it takes after dedup. All sizes are plaintext, before compression.
type Usage struct {
	Snapshots int
	// LogicalBytes is the sum, over all snapshots, of the size of every file
	// in the snapshot: what full copies would take.
	LogicalBytes int64
	// UniqueChunks and UniqueBytes count the distinct data chunks the
	// snapshots reference.
	UniqueChunks int64
	UniqueBytes  int64
	// TreeNodes and TreeBytes count the distinct tree nodes (directory
	// listings) the snapshots reference.
	TreeNodes int64
	TreeBytes int64
}

// DedupRatio is LogicalBytes divided by the bytes of all distinct chunks,
// data and tree nodes, before compression (DESIGN.md §2). It is 0 when
// there is nothing stored.
func (u Usage) DedupRatio() float64 {
	stored := u.UniqueBytes + u.TreeBytes
	if stored == 0 {
		return 0
	}
	return float64(u.LogicalBytes) / float64(stored)
}

// ComputeUsage walks the trees of the snapshots with the given roots. Each
// distinct tree node is fetched once, however many snapshots share it, so
// the cost grows with the number of distinct directories, not with the
// number of snapshots.
func ComputeUsage(ctx context.Context, store ChunkStore, roots []hash.ChunkID) (Usage, error) {
	w := &usageWalk{
		ctx:     ctx,
		store:   store,
		logical: make(map[hash.ChunkID]int64),
		chunks:  make(map[hash.ChunkID]struct{}),
	}
	w.u.Snapshots = len(roots)
	for _, r := range roots {
		n, err := w.tree(r)
		if err != nil {
			return Usage{}, err
		}
		w.u.LogicalBytes += n
	}
	return w.u, nil
}

type usageWalk struct {
	ctx     context.Context
	store   ChunkStore
	u       Usage
	logical map[hash.ChunkID]int64 // tree ID -> bytes of files below it
	chunks  map[hash.ChunkID]struct{}
}

// tree returns the total file size below tree node id, counting each
// distinct chunk and tree node into u the first time it is seen.
func (w *usageWalk) tree(id hash.ChunkID) (int64, error) {
	if n, ok := w.logical[id]; ok {
		return n, nil
	}
	if err := w.ctx.Err(); err != nil {
		return 0, err
	}
	data, err := w.store.Get(w.ctx, id)
	if err != nil {
		return 0, fmt.Errorf("usage: tree %s: %w", id.Short(), err)
	}
	node, err := tree.Decode(data)
	if err != nil {
		return 0, fmt.Errorf("usage: tree %s: %w", id.Short(), err)
	}
	w.u.TreeNodes++
	w.u.TreeBytes += int64(len(data))

	var total int64
	for _, e := range node.Entries {
		switch e.Type {
		case pb.EntryType_ENTRY_TYPE_FILE:
			total += int64(e.Size)
			for _, c := range e.Chunks {
				cid := tree.ChunkID(c.Id)
				if _, seen := w.chunks[cid]; !seen {
					w.chunks[cid] = struct{}{}
					w.u.UniqueChunks++
					w.u.UniqueBytes += int64(c.Size)
				}
			}
		case pb.EntryType_ENTRY_TYPE_DIR:
			n, err := w.tree(tree.ChunkID(e.Subtree))
			if err != nil {
				return 0, err
			}
			total += n
		}
	}
	w.logical[id] = total
	return total, nil
}

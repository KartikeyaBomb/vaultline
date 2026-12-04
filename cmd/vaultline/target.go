package main

import (
	"context"
	"errors"
	"path/filepath"

	"github.com/spf13/cobra"

	"github.com/KartikeyaBomb/vaultline/internal/catalog"
	"github.com/KartikeyaBomb/vaultline/internal/chunkstore"
	"github.com/KartikeyaBomb/vaultline/internal/client"
	"github.com/KartikeyaBomb/vaultline/internal/rpc"
)

// snapshotCatalog is the snapshot catalog of a target: the local JSON file
// for --store, or the node's SnapshotService for --node.
type snapshotCatalog interface {
	AddSnapshot(ctx context.Context, s catalog.Snapshot) error
	ListSnapshots(ctx context.Context, dataset string) ([]catalog.Snapshot, error)
	FindSnapshot(ctx context.Context, ref string) (catalog.Snapshot, error)
	LatestSnapshot(ctx context.Context, dataset string) (catalog.Snapshot, error)
}

// target is where backups go and restores come from.
type target struct {
	store    client.ChunkStore
	cat      snapshotCatalog
	usage    func(context.Context) (chunks, diskBytes int64, err error)
	localDir string // the store directory for --store; "" for --node
	close    func() error
}

// targetFlags are the --store and --node flags shared by the commands that
// read or write snapshots.
type targetFlags struct {
	store, node string
}

func (f *targetFlags) register(cmd *cobra.Command) {
	cmd.Flags().StringVar(&f.store, "store", "", "local store directory (default: data_dir from config)")
	cmd.Flags().StringVar(&f.node, "node", "", "address (host:port) of a node to use instead of a local store")
	cmd.MarkFlagsMutuallyExclusive("store", "node")
}

// openTarget opens the node named by --node, or else the local store in
// --store (default: the configured data dir).
func (a *app) openTarget(f targetFlags) (*target, error) {
	if f.node != "" {
		c, err := rpc.Dial(f.node, rpc.DialOptions{})
		if err != nil {
			return nil, err
		}
		return &target{store: c, cat: c, usage: c.StoreUsage, close: c.Close}, nil
	}
	dir := f.store
	if dir == "" {
		dir = a.cfg.DataDir
	}
	dir, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	s, err := chunkstore.Open(dir, chunkstore.Options{})
	if err != nil {
		return nil, err
	}
	return &target{
		store:    client.Local(s),
		cat:      localCatalog{catalog.Open(dir)},
		usage:    func(context.Context) (int64, int64, error) { return s.Usage() },
		localDir: dir,
		close:    s.Close,
	}, nil
}

// localCatalog gives the JSON catalog the snapshotCatalog methods.
type localCatalog struct{ c *catalog.Catalog }

func (l localCatalog) AddSnapshot(_ context.Context, s catalog.Snapshot) error { return l.c.Add(s) }

func (l localCatalog) ListSnapshots(_ context.Context, dataset string) ([]catalog.Snapshot, error) {
	all, err := l.c.List()
	if err != nil || dataset == "" {
		return all, err
	}
	var out []catalog.Snapshot
	for _, s := range all {
		if s.Dataset == dataset {
			out = append(out, s)
		}
	}
	return out, nil
}

func (l localCatalog) FindSnapshot(_ context.Context, ref string) (catalog.Snapshot, error) {
	return l.c.Find(ref)
}

func (l localCatalog) LatestSnapshot(_ context.Context, dataset string) (catalog.Snapshot, error) {
	return l.c.Latest(dataset)
}

// latestOrNone returns the dataset's latest snapshot, or a zero Snapshot if
// it has none yet.
func latestOrNone(ctx context.Context, cat snapshotCatalog, dataset string) (catalog.Snapshot, error) {
	s, err := cat.LatestSnapshot(ctx, dataset)
	if errors.Is(err, catalog.ErrNotFound) {
		return catalog.Snapshot{}, nil
	}
	return s, err
}

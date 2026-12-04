package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"

	"github.com/KartikeyaBomb/vaultline/internal/catalog"
	"github.com/KartikeyaBomb/vaultline/internal/client"
	"github.com/KartikeyaBomb/vaultline/internal/fileindex"
	"github.com/KartikeyaBomb/vaultline/internal/hash"
)

func newBackupCmd(a *app) *cobra.Command {
	var tf targetFlags
	var dataset, cacheDir string
	cmd := &cobra.Command{
		Use:   "backup <dir>",
		Short: "Back up a directory as a new snapshot",
		Long: "Back up a directory as a new snapshot of a dataset.\n\n" +
			"If the dataset already has a snapshot, files that haven't changed since\n" +
			"are not read again. A local file index in --cache-dir makes that check\n" +
			"precise (size, mtime, ctime, inode); without it, the previous snapshot's\n" +
			"size and mtime are used.",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			src, err := filepath.Abs(args[0])
			if err != nil {
				return err
			}
			if dataset == "" {
				dataset = filepath.Base(src)
			}
			if cacheDir == "" {
				if cacheDir, err = defaultCacheDir(); err != nil {
					return err
				}
			}
			t, err := a.openTarget(tf)
			if err != nil {
				return err
			}
			defer t.close()
			ctx := cmd.Context()
			parent, err := latestOrNone(ctx, t.cat, dataset)
			if err != nil {
				return err
			}

			opts := client.Options{Log: a.log, Exclude: []string{cacheDir}}
			if t.localDir != "" {
				opts.Exclude = append(opts.Exclude, t.localDir)
			}
			indexPath := fileindex.Path(cacheDir, dataset)
			if parent.ID != "" {
				opts.Parent = &client.Parent{Root: parent.Root, CreatedAt: parent.CreatedAt, Index: a.loadIndex(indexPath, parent.ID)}
			}

			start := time.Now()
			res, err := client.Backup(ctx, t.store, src, opts)
			if err != nil {
				return err
			}
			st := res.Stats
			snap := catalog.Snapshot{
				ID:             catalog.NewID(),
				Dataset:        dataset,
				Root:           res.Root,
				Parent:         parent.ID,
				Source:         src,
				CreatedAt:      start.UTC(),
				Files:          st.Files,
				Dirs:           st.Dirs,
				Symlinks:       st.Symlinks,
				LogicalBytes:   st.LogicalBytes,
				FilesUnchanged: st.FilesUnchanged,
				FilesChanged:   st.FilesChanged,
				FilesNew:       st.FilesNew,
				BytesRead:      st.BytesRead,
				NewChunks:      st.NewChunks,
				NewBytes:       st.NewBytes,
				NewTrees:       st.NewTrees,
				NewTreeBytes:   st.NewTreeBytes,
				DurationMs:     st.Duration.Milliseconds(),
			}
			if err := t.cat.AddSnapshot(ctx, snap); err != nil {
				return err
			}
			// Only after the snapshot is recorded: an index must never name a
			// snapshot the catalog doesn't have.
			res.Index.SnapshotID = snap.ID
			if err := res.Index.Save(indexPath); err != nil {
				a.log.Warn("can't save file index; the next backup will be slower", "err", err)
			}

			w := cmd.OutOrStdout()
			fmt.Fprintf(w, "snapshot %s saved\n", snap.ID)
			fmt.Fprintf(w, "  dataset   %s", dataset)
			if parent.ID != "" {
				fmt.Fprintf(w, " (parent %s)", parent.ID)
			}
			fmt.Fprintf(w, "\n  root      %s\n", res.Root)
			fmt.Fprintf(w, "  contents  %d files (%s), %d dirs, %d symlinks\n", st.Files, humanBytes(st.LogicalBytes), st.Dirs, st.Symlinks)
			fmt.Fprintf(w, "  files     %d unchanged, %d changed, %d new; read %s\n", st.FilesUnchanged, st.FilesChanged, st.FilesNew, humanBytes(st.BytesRead))
			fmt.Fprintf(w, "  stored    %d new chunks (%s), %d new trees (%s)\n", st.NewChunks, humanBytes(st.NewBytes), st.NewTrees, humanBytes(st.NewTreeBytes))
			if st.Skipped > 0 {
				fmt.Fprintf(w, "  skipped   %d entries (see warnings)\n", st.Skipped)
			}
			fmt.Fprintf(w, "  took      %s (%s/s read)\n", st.Duration.Round(time.Millisecond), rate(st.BytesRead, st.Duration))
			return nil
		},
	}
	tf.register(cmd)
	cmd.Flags().StringVar(&dataset, "dataset", "", "dataset name (default: the directory's base name)")
	cmd.Flags().StringVar(&cacheDir, "cache-dir", "", "where file indexes are kept (default: the user cache dir + /vaultline)")
	return cmd
}

// defaultCacheDir is $XDG_CACHE_HOME/vaultline or ~/.cache/vaultline on
// Linux, and ~/Library/Caches/vaultline on macOS.
func defaultCacheDir() (string, error) {
	d, err := os.UserCacheDir()
	if err != nil {
		return "", fmt.Errorf("no cache directory (set --cache-dir): %w", err)
	}
	return filepath.Join(d, "vaultline"), nil
}

// loadIndex returns the file index at path if it was built from snapshot
// parentID, and nil otherwise. A missing or unusable index only makes the
// backup slower, so problems are logged, not returned.
func (a *app) loadIndex(path, parentID string) *fileindex.Index {
	ix, err := fileindex.Load(path)
	switch {
	case errors.Is(err, os.ErrNotExist):
		a.log.Info("no file index; comparing against the previous snapshot instead", "path", path)
		return nil
	case err != nil:
		a.log.Warn("ignoring unreadable file index", "path", path, "err", err)
		return nil
	case ix.SnapshotID != parentID:
		a.log.Info("ignoring file index from a different snapshot", "path", path, "index", ix.SnapshotID, "parent", parentID)
		return nil
	}
	return ix
}

func newRestoreCmd(a *app) *cobra.Command {
	var tf targetFlags
	cmd := &cobra.Command{
		Use:   "restore <snapshot> <dest>",
		Short: "Restore a snapshot into an empty or new directory",
		Long: "Restore a snapshot into dest, which must not exist or must be empty.\n" +
			"<snapshot> is a snapshot ID, a unique prefix of one, or \"latest\".",
		Args: cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			t, err := a.openTarget(tf)
			if err != nil {
				return err
			}
			defer t.close()
			snap, err := t.cat.FindSnapshot(cmd.Context(), args[0])
			if err != nil {
				return err
			}
			start := time.Now()
			st, err := client.Restore(cmd.Context(), t.store, snap.Root, args[1], client.Options{Log: a.log})
			if err != nil {
				return err
			}
			took := time.Since(start)
			fmt.Fprintf(cmd.OutOrStdout(), "restored snapshot %s to %s: %d files (%s), %d dirs, %d symlinks in %s (%s/s)\n",
				snap.ID, args[1], st.Files, humanBytes(st.LogicalBytes), st.Dirs, st.Symlinks,
				took.Round(time.Millisecond), rate(st.LogicalBytes, took))
			return nil
		},
	}
	tf.register(cmd)
	return cmd
}

func newSnapshotsCmd(a *app) *cobra.Command {
	var tf targetFlags
	var dataset string
	cmd := &cobra.Command{
		Use:   "snapshots",
		Short: "List snapshots",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			t, err := a.openTarget(tf)
			if err != nil {
				return err
			}
			defer t.close()
			snaps, err := t.cat.ListSnapshots(cmd.Context(), dataset)
			if err != nil {
				return err
			}
			w := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 0, 2, ' ', 0)
			fmt.Fprintln(w, "ID\tDATASET\tCREATED\tFILES\tSIZE\tREAD\tNEW")
			for _, s := range snaps {
				fmt.Fprintf(w, "%s\t%s\t%s\t%d\t%s\t%s\t%s\n", s.ID, s.Dataset,
					s.CreatedAt.Local().Format("2006-01-02 15:04:05"), s.Files,
					humanBytes(s.LogicalBytes), humanBytes(s.BytesRead), humanBytes(s.NewBytes+s.NewTreeBytes))
			}
			if err := w.Flush(); err != nil {
				return err
			}
			if len(snaps) == 0 {
				fmt.Fprintln(cmd.ErrOrStderr(), "no snapshots")
			}
			return nil
		},
	}
	tf.register(cmd)
	cmd.Flags().StringVar(&dataset, "dataset", "", "only list snapshots of this dataset")
	return cmd
}

func newStatsCmd(a *app) *cobra.Command {
	var tf targetFlags
	var dataset string
	cmd := &cobra.Command{
		Use:   "stats",
		Short: "Show logical vs. unique bytes and the dedup ratio",
		Long: "Show how much data the snapshots hold and how much they take after dedup.\n\n" +
			"The dedup ratio is the total size of every snapshot divided by the size of\n" +
			"the distinct chunks they reference, before compression. Compression is\n" +
			"reported separately, from the chunk files on disk.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			t, err := a.openTarget(tf)
			if err != nil {
				return err
			}
			defer t.close()
			snaps, err := t.cat.ListSnapshots(cmd.Context(), dataset)
			if err != nil {
				return err
			}
			roots := make([]hash.ChunkID, len(snaps))
			for i, sn := range snaps {
				roots[i] = sn.Root
			}
			u, err := client.ComputeUsage(cmd.Context(), t.store, roots)
			if err != nil {
				return err
			}
			w := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 0, 2, ' ', 0)
			scope := "all datasets"
			if dataset != "" {
				scope = "dataset " + dataset
			}
			fmt.Fprintf(w, "snapshots\t%d\t(%s)\n", u.Snapshots, scope)
			fmt.Fprintf(w, "logical size\t%s\tsum of every snapshot's files\n", humanBytes(u.LogicalBytes))
			fmt.Fprintf(w, "unique data\t%s\t%d chunks\n", humanBytes(u.UniqueBytes), u.UniqueChunks)
			fmt.Fprintf(w, "tree metadata\t%s\t%d tree nodes\n", humanBytes(u.TreeBytes), u.TreeNodes)
			fmt.Fprintf(w, "dedup ratio\t%.2fx\tlogical ÷ (unique data + trees), before compression\n", u.DedupRatio())
			if dataset == "" {
				// Disk usage covers the whole store, so only show it unfiltered.
				n, disk, err := t.usage(cmd.Context())
				if err != nil {
					return err
				}
				fmt.Fprintf(w, "on disk\t%s\t%d chunk files, zstd-compressed", humanBytes(disk), n)
				if plain := u.UniqueBytes + u.TreeBytes; disk > 0 && plain > 0 {
					fmt.Fprintf(w, " (%.2fx)", float64(plain)/float64(disk))
				}
				fmt.Fprintln(w)
			}
			return w.Flush()
		},
	}
	tf.register(cmd)
	cmd.Flags().StringVar(&dataset, "dataset", "", "only count snapshots of this dataset")
	return cmd
}

// rate formats bytes per second, e.g. "120.5 MiB".
func rate(n int64, d time.Duration) string {
	if d <= 0 {
		return "-"
	}
	return humanBytes(int64(float64(n) / d.Seconds()))
}

// humanBytes formats n with binary units, e.g. "1.5 MiB".
func humanBytes(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := int64(unit), 0
	for m := n / unit; m >= unit; m /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(n)/float64(div), "KMGTPE"[exp])
}

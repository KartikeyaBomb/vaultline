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
	"github.com/KartikeyaBomb/vaultline/internal/chunkstore"
	"github.com/KartikeyaBomb/vaultline/internal/client"
)

// storeDir returns --store if set, otherwise the configured data dir.
func (a *app) storeDir(flag string) string {
	if flag != "" {
		return flag
	}
	return a.cfg.DataDir
}

func newBackupCmd(a *app) *cobra.Command {
	var store, dataset string
	cmd := &cobra.Command{
		Use:   "backup <dir>",
		Short: "Back up a directory as a new snapshot",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			src, err := filepath.Abs(args[0])
			if err != nil {
				return err
			}
			if dataset == "" {
				dataset = filepath.Base(src)
			}
			dir := a.storeDir(store)
			s, err := chunkstore.Open(dir, chunkstore.Options{})
			if err != nil {
				return err
			}
			defer s.Close()
			cat := catalog.Open(dir)
			parent, err := cat.Latest(dataset)
			if err != nil && !errors.Is(err, catalog.ErrNotFound) {
				return err
			}

			start := time.Now()
			root, st, err := client.Backup(cmd.Context(), s, src, client.Options{Log: a.log})
			if err != nil {
				return err
			}
			snap := catalog.Snapshot{
				ID:           catalog.NewID(),
				Dataset:      dataset,
				Root:         root,
				Parent:       parent.ID,
				Source:       src,
				CreatedAt:    start.UTC(),
				Files:        st.Files,
				Dirs:         st.Dirs,
				Symlinks:     st.Symlinks,
				LogicalBytes: st.LogicalBytes,
				NewChunks:    st.NewChunks,
				NewBytes:     st.NewBytes,
			}
			if err := cat.Add(snap); err != nil {
				return err
			}

			w := cmd.OutOrStdout()
			fmt.Fprintf(w, "snapshot %s saved\n", snap.ID)
			fmt.Fprintf(w, "  dataset   %s", dataset)
			if parent.ID != "" {
				fmt.Fprintf(w, " (parent %s)", parent.ID)
			}
			fmt.Fprintf(w, "\n  root      %s\n", root)
			fmt.Fprintf(w, "  contents  %d files (%s), %d dirs, %d symlinks\n", st.Files, humanBytes(st.LogicalBytes), st.Dirs, st.Symlinks)
			fmt.Fprintf(w, "  stored    %d new chunks (%s)\n", st.NewChunks, humanBytes(st.NewBytes))
			if st.Skipped > 0 {
				fmt.Fprintf(w, "  skipped   %d entries (see warnings)\n", st.Skipped)
			}
			fmt.Fprintf(w, "  took      %s\n", time.Since(start).Round(time.Millisecond))
			return nil
		},
	}
	cmd.Flags().StringVar(&store, "store", "", "store directory (default: data_dir from config)")
	cmd.Flags().StringVar(&dataset, "dataset", "", "dataset name (default: the directory's base name)")
	return cmd
}

func newRestoreCmd(a *app) *cobra.Command {
	var store string
	cmd := &cobra.Command{
		Use:   "restore <snapshot> <dest>",
		Short: "Restore a snapshot into an empty or new directory",
		Long: "Restore a snapshot into dest, which must not exist or must be empty.\n" +
			"<snapshot> is a snapshot ID, a unique prefix of one, or \"latest\".",
		Args: cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			dir := a.storeDir(store)
			snap, err := catalog.Open(dir).Find(args[0])
			if err != nil {
				return err
			}
			s, err := chunkstore.Open(dir, chunkstore.Options{})
			if err != nil {
				return err
			}
			defer s.Close()
			start := time.Now()
			st, err := client.Restore(cmd.Context(), s, snap.Root, args[1], client.Options{Log: a.log})
			if err != nil {
				return err
			}
			took := time.Since(start)
			fmt.Fprintf(cmd.OutOrStdout(), "restored snapshot %s to %s: %d files (%s), %d dirs, %d symlinks in %s (%s/s)\n",
				snap.ID, args[1], st.Files, humanBytes(st.LogicalBytes), st.Dirs, st.Symlinks,
				took.Round(time.Millisecond), humanBytes(int64(float64(st.LogicalBytes)/took.Seconds())))
			return nil
		},
	}
	cmd.Flags().StringVar(&store, "store", "", "store directory (default: data_dir from config)")
	return cmd
}

func newSnapshotsCmd(a *app) *cobra.Command {
	var store, dataset string
	cmd := &cobra.Command{
		Use:   "snapshots",
		Short: "List snapshots",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			snaps, err := catalog.Open(a.storeDir(store)).List()
			if err != nil {
				return err
			}
			w := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 0, 2, ' ', 0)
			fmt.Fprintln(w, "ID\tDATASET\tCREATED\tFILES\tSIZE\tNEW")
			n := 0
			for _, s := range snaps {
				if dataset != "" && s.Dataset != dataset {
					continue
				}
				n++
				fmt.Fprintf(w, "%s\t%s\t%s\t%d\t%s\t%s\n", s.ID, s.Dataset,
					s.CreatedAt.Local().Format("2006-01-02 15:04:05"), s.Files,
					humanBytes(s.LogicalBytes), humanBytes(s.NewBytes))
			}
			if err := w.Flush(); err != nil {
				return err
			}
			if n == 0 {
				fmt.Fprintln(os.Stderr, "no snapshots")
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&store, "store", "", "store directory (default: data_dir from config)")
	cmd.Flags().StringVar(&dataset, "dataset", "", "only list snapshots of this dataset")
	return cmd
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

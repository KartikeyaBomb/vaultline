package main

import (
	"errors"
	"fmt"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/spf13/cobra"
	"google.golang.org/grpc"

	"github.com/KartikeyaBomb/vaultline/internal/catalog"
	"github.com/KartikeyaBomb/vaultline/internal/chunkstore"
	"github.com/KartikeyaBomb/vaultline/internal/rpc"
)

// DefaultListen is loopback only: the node has no authentication yet, so
// listening on other interfaces must be asked for explicitly.
const DefaultListen = "127.0.0.1:7400"

// nodeIDFile records which node a data directory belongs to.
const nodeIDFile = "node.id"

// shutdownGrace is how long in-flight calls get to finish on shutdown.
const shutdownGrace = 10 * time.Second

func newNodeCmd(a *app) *cobra.Command {
	var id, listen string
	cmd := &cobra.Command{
		Use:   "node",
		Short: "Run a storage node",
		Long: "Run a storage node: a gRPC server for the chunk store and snapshot catalog\n" +
			"in --data-dir. Clients reach it with --node host:port.\n\n" +
			"The node has no authentication or TLS yet. It listens on " + DefaultListen + "\n" +
			"by default; only use --listen on other interfaces inside a trusted network.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			dir, err := filepath.Abs(a.cfg.DataDir)
			if err != nil {
				return err
			}
			if err := claimDataDir(dir, id); err != nil {
				return err
			}
			store, err := chunkstore.Open(dir, chunkstore.Options{})
			if err != nil {
				return err
			}
			defer store.Close()

			lis, err := net.Listen("tcp", listen)
			if err != nil {
				return err
			}
			srv := grpc.NewServer(rpc.ServerOptions()...)
			rpc.Register(srv, store, catalog.Open(dir), a.log.With("node", id))

			ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			go func() {
				<-ctx.Done()
				a.log.Info("shutting down", "node", id)
				stopGracefully(srv, shutdownGrace)
			}()

			a.log.Info("node started", "node", id, "addr", lis.Addr().String(), "data_dir", dir)
			fmt.Fprintf(cmd.OutOrStdout(), "node %s listening on %s\n", id, lis.Addr())
			if err := srv.Serve(lis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
				return err
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&id, "id", "", "node ID, e.g. node-1 (required)")
	cmd.Flags().StringVar(&listen, "listen", DefaultListen, "address to serve gRPC on")
	cmd.MarkFlagRequired("id")
	return cmd
}

// claimDataDir records id in dir on first start and refuses to start a
// different node on a directory that already belongs to one.
func claimDataDir(dir, id string) error {
	if strings.TrimSpace(id) != id || id == "" || strings.ContainsAny(id, "/\\\n") {
		return fmt.Errorf("invalid node id %q", id)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	p := filepath.Join(dir, nodeIDFile)
	b, err := os.ReadFile(p)
	switch {
	case errors.Is(err, os.ErrNotExist):
		return os.WriteFile(p, []byte(id+"\n"), 0o644)
	case err != nil:
		return err
	}
	if have := strings.TrimSpace(string(b)); have != id {
		return fmt.Errorf("data dir %s belongs to node %q, not %q", dir, have, id)
	}
	return nil
}

// stopGracefully lets in-flight calls finish, but no longer than grace.
func stopGracefully(srv *grpc.Server, grace time.Duration) {
	done := make(chan struct{})
	go func() {
		srv.GracefulStop()
		close(done)
	}()
	t := time.NewTimer(grace)
	defer t.Stop()
	select {
	case <-done:
	case <-t.C:
		srv.Stop()
	}
}

// Command overlay-engine is the Go overlay host: go-overlay-services' engine
// (pinned, one-patch fork) on its MongoDB storage, with overlay-bridge's
// pkg/spv as the only verifier and the bridge's header store as the chain
// tracker. It replaces the TypeScript host (overlay-blueprints) path for path.
//
// It never propagates: no advertiser, no SHIP/SLAP trackers, no broadcaster
// (ruling D3: the fabric is the propagation).
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/lightwebinc/overlay-engine/internal/config"
	"github.com/lightwebinc/overlay-engine/internal/host"

	// Compiled-in modules. OVERLAY_MODULES chooses which are mounted.
	_ "github.com/lightwebinc/overlay-engine/modules/anytx"
)

// Version is stamped at build time (-X main.Version=...).
var Version = "dev"

func main() {
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	if err := run(log); err != nil {
		fmt.Fprintf(os.Stderr, "overlay-engine: %v\n", err)
		var ce *config.Error
		if errors.As(err, &ce) || errors.Is(err, host.ErrAssert) {
			// A misconfiguration: say what is wrong, stop before the port opens.
			os.Exit(2)
		}
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	log.Info("overlay engine starting", "version", Version, "topics", cfg.Topics, "modules", cfg.Modules, "port", cfg.Port)

	h, err := host.New(ctx, cfg, Version, log)
	if err != nil {
		return err
	}
	defer func() {
		cctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = h.Close(cctx)
	}()
	log.Info("engine built: admission path, no advertiser, verifier overlay-bridge pkg/spv",
		"network", cfg.Network, "finality", cfg.Finality, "database", cfg.MongoDatabase)
	h.Start(ctx)
	log.Info("root reconciliation from the header lane", "depth", cfg.ReconcileDepth, "every", cfg.ReconcileEvery)

	srv := &http.Server{
		Addr:              net.JoinHostPort(cfg.Listen, strconv.Itoa(cfg.Port)),
		Handler:           h.Handler,
		ReadHeaderTimeout: 10 * time.Second,
	}
	errCh := make(chan error, 1)
	go func() { errCh <- srv.ListenAndServe() }()
	log.Info("listening", "addr", srv.Addr, "ready", h.Ready())
	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
	}
	log.Info("stopping")
	sctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	return srv.Shutdown(sctx)
}

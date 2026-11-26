// Command overlay-engine is the Go overlay host: go-overlay-services' engine
// (a pinned release, unmodified) on this repository's own storage (pkg/store: a
// Pebble or SQLite index and BEEF blobs as files), with overlay-bridge's
// pkg/spv as the only verifier and the bridge's header store as the chain
// tracker. It replaces the TypeScript host (overlay-blueprints) path for path.
//
// It never propagates: no advertiser, no SHIP/SLAP trackers, no broadcaster
// (ruling D3: the fabric is the propagation).
//
//	overlay-engine                 run the host (configuration from the environment and
//	                               OVERLAY_ENV_FILE; SIGHUP reads the topic settings again)
//	overlay-engine store <cmd>     inspect, back up or maintain a store (see store.go)
//	overlay-engine version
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

	"github.com/lightwebinc/overlay-bridge/pkg/secpverify"

	"github.com/lightwebinc/overlay-engine/internal/config"
	"github.com/lightwebinc/overlay-engine/internal/host"

	// Compiled-in modules. OVERLAY_MODULES chooses which are mounted.
	_ "github.com/lightwebinc/overlay-engine/modules/anytx"
	_ "github.com/lightwebinc/overlay-engine/modules/bbox"
	_ "github.com/lightwebinc/overlay-engine/modules/bchat"
	_ "github.com/lightwebinc/overlay-engine/modules/bdns"
	_ "github.com/lightwebinc/overlay-engine/modules/blogs"
	_ "github.com/lightwebinc/overlay-engine/modules/borg"
	_ "github.com/lightwebinc/overlay-engine/modules/bsecret"
	_ "github.com/lightwebinc/overlay-engine/modules/bstore"
	_ "github.com/lightwebinc/overlay-engine/modules/bweb"
	_ "github.com/lightwebinc/overlay-engine/modules/finger"
)

// Version is stamped at build time (-X main.Version=...).
var Version = "dev"

func main() {
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "store":
			os.Exit(storeMain(os.Args[2:]))
		case "version", "-version", "--version":
			fmt.Println("overlay-engine", Version)
			return
		case "help", "-h", "--help":
			fmt.Fprintln(os.Stderr, "usage: overlay-engine [store <stats|get|scan|check|checkpoint|restore|gc|prune|drop-topic> ...] [version]")
			return
		}
	}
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
	// SIGHUP is caught before anything else, so a reload sent while the host
	// is still building (a unit restarted and reloaded in one go) waits to be
	// served rather than ending the process (Go's default for SIGHUP).
	hup := make(chan os.Signal, 1)
	signal.Notify(hup, syscall.SIGHUP)
	defer signal.Stop(hup)
	src, get, err := config.NewSource()
	if err != nil {
		return err
	}
	// The topics local applications asked for, laid over the settings.
	pre, err := config.LoadFrom(get)
	if err != nil {
		return err
	}
	dyn, dropped, err := config.OpenDynamicDropped(pre.DynamicFile, pre.Dynamic)
	if err != nil {
		return err
	}
	if len(dropped) > 0 {
		log.Warn("dynamic topics: asks left out at start (outside the host's bounds, or past OVERLAY_TOPICS_DYNAMIC_MAX); the file loses them at its next write",
			"ids", dropped)
	}
	get = dyn.Layer(get)
	cfg, err := config.LoadFrom(get)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	log.Info("overlay engine starting", "version", Version, "topics", cfg.Topics, "modules", cfg.Modules, "port", cfg.Port)
	// Before anything verifies: go-sdk's ECDSA hooks, process-wide.
	if cfg.SigVerifier != "sdk" {
		secpverify.Install()
	}
	log.Info("ECDSA verifier", "sig_verifier", cfg.SigVerifier)
	if cfg.PprofListen != "" {
		startPprof(ctx, cfg.PprofListen, log)
	}

	h, err := host.NewFrom(ctx, cfg, get, Version, log)
	if err != nil {
		return err
	}
	rl := host.NewReloader(ctx, h, src, Version, log, nil)
	rl.SetDynamic(dyn)
	if dyn != nil {
		log.Info("dynamic topics: local applications may ask for topics (/admin/topics)", "file", cfg.DynamicFile, "entries", len(dyn.List()))
		go rl.RunExpiry(ctx, 30*time.Second)
	}
	defer func() {
		cctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = rl.Close(cctx)
	}()
	log.Info("engine built: ordinary path, no advertiser, verifier overlay-bridge pkg/spv",
		"network", cfg.Network, "finality", cfg.Finality, "index", cfg.IndexURL, "blobs", cfg.BlobsURL,
		"wal_sync", cfg.WALSync, "retention_blocks", cfg.RetentionBlocks)
	h.Start(ctx)
	log.Info("root reconciliation from the header lane", "depth", cfg.ReconcileDepth, "every", cfg.ReconcileEvery)
	if len(cfg.GASPPeers) > 0 {
		log.Info("GASP catch-up: pulling from peers", "peers", cfg.GASPPeers, "every", cfg.GASPInterval,
			"concurrency", cfg.GASPConcurrency, "shed_watch", cfg.GASPShedURL)
	} else {
		log.Info("GASP catch-up off: no OVERLAY_GASP_PEERS (the peer routes are still served to OVERLAY_GASP_ALLOW)")
	}

	srv := &http.Server{
		Addr:              net.JoinHostPort(cfg.Listen, strconv.Itoa(cfg.Port)),
		Handler:           rl,
		ReadHeaderTimeout: 10 * time.Second,
	}
	errCh := make(chan error, 1)
	go func() { errCh <- srv.ListenAndServe() }()
	// SIGHUP reads the topic settings again: a topic added to or dropped
	// from OVERLAY_ENV_FILE is served without a restart (host Reloader).
	if src.File() == "" {
		log.Info("OVERLAY_ENV_FILE is not set: a reload reads the process environment, which does not change, so it changes nothing")
	} else {
		log.Info("topic settings reload on SIGHUP or POST /admin/reload", "file", src.File())
	}
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-hup:
				if _, err := rl.Reload(ctx); err != nil {
					log.Error("reload", "err", err)
				}
			}
		}
	}()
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

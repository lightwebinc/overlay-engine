// Package host is the Go overlay host as a library: what the overlay-engine
// binary runs, for a binary that mounts modules of its own.
//
// The host is go-overlay-services' engine (a pinned release, unmodified) on
// this repository's own storage (pkg/store: a Pebble or SQLite index and BEEF
// blobs as files), with overlay-bridge's pkg/spv as the only verifier and the
// bridge's header store as the chain tracker. It serves the same paths and
// wire shapes as the TypeScript reference host (overlay-blueprints). It never
// propagates: no advertiser, no SHIP/SLAP trackers, no broadcaster (the
// delivery fabric is the propagation).
//
// A binary is a main function that calls Main:
//
//	func main() {
//		os.Exit(host.Main(host.Options{Name: "my-host", Version: version}))
//	}
//
// The modules it may mount are those its imports register in init
// (module.Register) and those Options.Modules names; OVERLAY_MODULES chooses
// which of them a host mounts. docs/configuration.md lists the settings.
package host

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
	ihost "github.com/lightwebinc/overlay-engine/internal/host"
	"github.com/lightwebinc/overlay-engine/internal/hostevidence"
	"github.com/lightwebinc/overlay-engine/internal/metrics"
	"github.com/lightwebinc/overlay-engine/pkg/module"
)

// Options is what a binary says of itself.
type Options struct {
	// Name is the binary's name in its usage, version and error lines.
	// Empty is "overlay-engine".
	Name string
	// Version is the build's version: logged at start, answered by the
	// version command and written into a checkpoint. Empty is "dev".
	Version string
	// Modules are registered before the host is built, beside the modules
	// the binary's imports register in init. A name registered twice
	// panics, as module.Register does.
	Modules []Module
}

// Module is one module a binary carries: its name in OVERLAY_MODULES and
// its factory.
type Module struct {
	Name string
	New  module.Factory
}

// Main runs the binary's command line (os.Args) and returns its exit code:
//
//	<name>                 run the host (configuration from the environment and
//	                       OVERLAY_ENV_FILE; SIGHUP reads the topic settings again)
//	<name> store <cmd>     inspect, back up or maintain a store
//	<name> version
//
// The host runs until SIGTERM or SIGINT. The exit code is 0 for a clean
// stop, 2 for a misconfiguration (said on standard error before the port
// opens) or a misuse of the command line, 1 for any other failure.
func Main(o Options) int {
	if o.Name == "" {
		o.Name = "overlay-engine"
	}
	if o.Version == "" {
		o.Version = "dev"
	}
	for _, m := range o.Modules {
		module.Register(m.Name, m.New)
	}
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "store":
			return storeMain(o.Name, o.Version, os.Args[2:])
		case "fund", "withdraw":
			_, get, err := config.NewSource()
			if err != nil {
				fmt.Fprintf(os.Stderr, "%s %s: %v\n", o.Name, os.Args[1], err)
				return 2
			}
			return hostevidence.Main(os.Args[1], os.Args[2:], get, os.Stdout, os.Stderr)
		case "version", "-version", "--version":
			fmt.Println(o.Name, o.Version)
			return 0
		case "help", "-h", "--help":
			fmt.Fprintln(os.Stderr, "usage: "+o.Name+" [store <stats|get|scan|check|checkpoint|restore|gc|prune|drop-topic> ...] [fund ...] [withdraw ...] [version]")
			return 0
		}
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	if err := run(o.Version, log); err != nil {
		fmt.Fprintf(os.Stderr, "%s: %v\n", o.Name, err)
		var ce *config.Error
		if errors.As(err, &ce) || errors.Is(err, ihost.ErrAssert) {
			// A misconfiguration: say what is wrong, stop before the port opens.
			return 2
		}
		return 1
	}
	return 0
}

// run is the host from start to a signal: the configuration, the engine,
// the listener, and a reload on SIGHUP.
func run(version string, log *slog.Logger) error {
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
	log.Info("overlay engine starting", "version", version, "topics", cfg.Topics, "modules", cfg.Modules, "port", cfg.Port)
	// Before anything verifies: go-sdk's ECDSA hooks, process-wide.
	if cfg.SigVerifier != "sdk" {
		secpverify.Install()
	}
	log.Info("ECDSA verifier", "sig_verifier", cfg.SigVerifier)
	if cfg.PprofListen != "" {
		startPprof(ctx, cfg.PprofListen, log)
	}

	h, err := ihost.NewFrom(ctx, cfg, get, version, log)
	if err != nil {
		return err
	}
	// Host stamps (internal/hostevidence): only with a home, which the
	// operator creates by funding it.
	hs, err := openHostStamps(get, log)
	if err != nil {
		_ = h.Close(context.Background())
		return err
	}
	var wire func(*ihost.Host)
	if hs != nil {
		defer hs.Close()
		h.Metrics.Reg.MustRegister(hs.Collector(metrics.Namespace))
		wire = func(h *ihost.Host) {
			h.SetEvidence(func() (any, bool) { return hs.Answer(), true })
			hs.SetTopics(h.TopicNames())
		}
		go hs.Run(ctx)
	}
	rl := ihost.NewReloader(ctx, h, src, version, log, wire)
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
			"concurrency", cfg.GASPConcurrency, "per_peer", cfg.GASPRoundPerPeer, "budget", cfg.GASPRoundBudget,
			"peer_failures", cfg.GASPPeerFailures, "shed_watch", cfg.GASPShedURL)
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

// openHostStamps opens the host stamp service when its home exists, and
// says why none runs when it does not.
func openHostStamps(get func(string) string, log *slog.Logger) (*hostevidence.Service, error) {
	s, err := hostevidence.Load(get)
	if err != nil {
		return nil, config.Errorf("host stamps: %v", err)
	}
	if !s.Exists() {
		log.Info("host stamps off: no home (overlay-engine fund creates one)", "home", s.Home)
		return nil, nil
	}
	svc, err := hostevidence.Open(s, log)
	if err != nil {
		return nil, config.Errorf("host stamps: the home %s: %v", s.Home, err)
	}
	return svc, nil
}

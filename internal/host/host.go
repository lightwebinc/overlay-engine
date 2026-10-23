// Package host wires the whole Go overlay host: storage, chain tracker,
// modules, the engine, the pipeline, readiness, root reconciliation and the
// HTTP surface. The binary and the integration test both build it here, so
// the test exercises exactly what runs.
package host

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"runtime/debug"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/go-overlay-services/pkg/core/engine"

	"github.com/lightwebinc/overlay-engine/internal/config"
	"github.com/lightwebinc/overlay-engine/internal/httpapi"
	"github.com/lightwebinc/overlay-engine/internal/metrics"
	"github.com/lightwebinc/overlay-engine/internal/pipeline"
	"github.com/lightwebinc/overlay-engine/internal/reconcile"
	"github.com/lightwebinc/overlay-engine/internal/store"
	"github.com/lightwebinc/overlay-engine/internal/tracker"
	"github.com/lightwebinc/overlay-engine/pkg/module"
)

// ErrAssert is a startup assertion that failed: a misconfiguration.
var ErrAssert = errors.New("startup assertion failed")

// Host is one running overlay host.
type Host struct {
	Handler  http.Handler
	Engine   *engine.Engine
	Store    *store.Store
	Pipeline *pipeline.Pipeline
	Metrics  *metrics.Metrics
	Tracker  *tracker.Bridge

	reconciler *reconcile.Reconciler
	ready      atomic.Bool
	log        *slog.Logger
}

// New builds a host. It opens storage; Close releases it.
func New(ctx context.Context, cfg *config.Config, version string, log *slog.Logger) (*Host, error) {
	m := metrics.New(cfg.Topics)
	m.BuildInfo.WithLabelValues(version, "go-overlay-services+lightwebinc-verifier",
		depVersion("github.com/bsv-blockchain/go-overlay-services"),
		depVersion("github.com/bsv-blockchain/go-sdk"),
		depVersion("github.com/lightwebinc/overlay-bridge")).Set(1)

	trk := tracker.NewBridge(cfg.ChainTrackerURL)

	octx, cancel := context.WithTimeout(ctx, 60*time.Second)
	st, err := store.Open(octx, store.Config{
		URI: cfg.MongoURI, Database: cfg.MongoDatabase, Lease: cfg.MongoLease,
		Scope: engine.StorageScope{Network: string(cfg.Network), GenesisHash: cfg.GenesisHash, NodeID: cfg.NodeID},
	})
	cancel()
	if err != nil {
		return nil, err
	}
	h, err := build(cfg, m, trk, st, log)
	if err != nil {
		cctx, ccancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer ccancel()
		return nil, errors.Join(err, st.Close(cctx))
	}
	return h, nil
}

func build(cfg *config.Config, m *metrics.Metrics, trk *tracker.Bridge, st *store.Store, log *slog.Logger) (*Host, error) {
	mounted, err := module.Mount(cfg.Modules, module.Host{Topics: cfg.Topics, Storage: st, Registerer: m.Reg, Log: log}, m)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrAssert, err)
	}
	for name, owner := range mounted.Owner {
		log.Info("mounted", "name", name, "module", owner)
	}
	restored, err := mounted.Restore(context.Background(), module.Host{Topics: cfg.Topics, Storage: st, Registerer: m.Reg, Log: log})
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrAssert, err)
	}
	for name, n := range restored {
		log.Info("restored", "lookup", name, "outputs", n)
	}
	sync := make(map[string]engine.SyncConfiguration, len(cfg.Topics))
	for _, t := range cfg.Topics {
		sync[t] = engine.SyncConfiguration{Type: engine.SyncConfigurationNone}
	}
	eng := engine.NewEngine(&engine.Config{
		Managers:          mounted.TopicManagers,
		LookupServices:    mounted.LookupServices,
		Storage:           st,
		ChainTracker:      trk,
		SHIPTrackers:      []string{},
		SLAPTrackers:      []string{},
		SyncConfiguration: sync,
		// Advertiser and Broadcaster nil: the engine never propagates and
		// never broadcasts (D3).
	})
	pipe := &pipeline.Pipeline{
		Engine: eng, Tracker: trk, Network: cfg.Network, Finality: cfg.Finality,
		VerifyTimeout: cfg.VerifyTimeout, MinFeeSatPerKB: cfg.MinFeeSatPerKB,
		Metrics: m, Log: log,
	}
	eng.Verifier = pipe.EngineVerifier

	// Ruling #55: the tracker is injected and non-nil; the admission path is
	// the only commit path; nothing propagates.
	switch {
	case eng.ChainTracker == nil:
		return nil, fmt.Errorf("%w: engine has no chain tracker", ErrAssert)
	case eng.Verifier == nil:
		return nil, fmt.Errorf("%w: engine has no verifier", ErrAssert)
	case engine.GetAdmissionStorage(eng.Storage) == nil:
		return nil, fmt.Errorf("%w: storage does not advertise %s", ErrAssert, engine.AdmissionStorageProtocol)
	case eng.Advertiser != nil || eng.Broadcaster != nil:
		return nil, fmt.Errorf("%w: an advertiser or broadcaster is configured; this host never propagates", ErrAssert)
	}
	h := &Host{Engine: eng, Store: st, Pipeline: pipe, Metrics: m, Tracker: trk, log: log}
	h.reconciler = &reconcile.Reconciler{Headers: trk, Storage: st, Topics: cfg.Topics, Depth: cfg.ReconcileDepth,
		Every: cfg.ReconcileEvery, Metrics: m, Log: log}
	h.Handler = httpapi.Handler(httpapi.Deps{
		Submit: pipe, Lookup: eng, Topics: cfg.Topics, Ready: h.ready.Load, Metrics: m, Log: log,
	})
	return h, nil
}

// Start runs readiness probing and root reconciliation until ctx ends.
func (h *Host) Start(ctx context.Context) {
	h.Probe(ctx)
	go func() {
		t := time.NewTicker(10 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				h.Probe(ctx)
			}
		}
	}()
	go h.reconciler.Run(ctx)
}

// Probe re-checks readiness: storage and the chain tracker both answer.
func (h *Host) Probe(ctx context.Context) bool {
	pctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	err := h.Store.Ping(pctx)
	if err == nil {
		_, err = h.Tracker.FreshHeight(pctx)
	}
	was := h.ready.Swap(err == nil)
	if was && err != nil {
		h.log.Warn("readiness lost", "err", err)
	}
	if err == nil {
		h.Metrics.Ready.Set(1)
	} else {
		h.Metrics.Ready.Set(0)
	}
	return err == nil
}

// Reconcile runs one root reconciliation pass now.
func (h *Host) Reconcile(ctx context.Context) error { return h.reconciler.Once(ctx) }

// Ready reports the last readiness probe.
func (h *Host) Ready() bool { return h.ready.Load() }

// Close releases storage.
func (h *Host) Close(ctx context.Context) error { return h.Store.Close(ctx) }

// depVersion reports a linked module's version, with "+fork" for a replace.
func depVersion(path string) string {
	bi, ok := debug.ReadBuildInfo()
	if !ok {
		return "unknown"
	}
	for _, d := range bi.Deps {
		if d.Path == path {
			if d.Replace != nil {
				return d.Version + "+fork"
			}
			return d.Version
		}
	}
	return "unknown"
}

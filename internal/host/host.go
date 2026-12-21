// Package host wires the whole Go overlay host: storage, chain tracker,
// modules, the engine, the pipeline, readiness, root reconciliation,
// retention, GASP catch-up and the HTTP surface. The binary and the
// integration test both build it here, so the test exercises exactly what
// runs.
package host

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"runtime/debug"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/go-overlay-services/pkg/core/engine"
	bmodule "github.com/lightwebinc/bcommon/module"
	"github.com/lightwebinc/bcommon/termsroute"

	"github.com/lightwebinc/overlay-engine/internal/bridgetrust"
	"github.com/lightwebinc/overlay-engine/internal/catchup"
	"github.com/lightwebinc/overlay-engine/internal/config"
	"github.com/lightwebinc/overlay-engine/internal/httpapi"
	"github.com/lightwebinc/overlay-engine/internal/metrics"
	"github.com/lightwebinc/overlay-engine/internal/pipeline"
	"github.com/lightwebinc/overlay-engine/internal/reconcile"
	"github.com/lightwebinc/overlay-engine/internal/safe"
	"github.com/lightwebinc/overlay-engine/internal/tracker"
	"github.com/lightwebinc/overlay-engine/pkg/module"
	"github.com/lightwebinc/overlay-engine/pkg/store"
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
	// Syncer is the GASP catch-up (internal/catchup); it pulls only with
	// peers configured.
	Syncer *catchup.Syncer
	// Gate is the catch-up hold (nil when off: no OVERLAY_GASP_SHED_URL,
	// no peers, or OVERLAY_CATCHUP_HOLD=false).
	Gate *catchup.Gate

	cfg    *config.Config
	getenv func(string) string
	// onReload serves POST /admin/reload once a Reloader serves this host;
	// onTopics serves /admin/topics.
	onReload atomic.Pointer[func(context.Context) (any, error)]
	onTopics atomic.Pointer[httpapi.TopicsAdmin]
	// onEvidence answers GET /hostEvidence once SetEvidence is called.
	onEvidence atomic.Pointer[func() (any, bool)]
	// insts are the module instances mounted; a reload may keep some.
	insts []*module.Instance
	// stop ends what Start started; nil before Start.
	stop context.CancelFunc
	// work counts what Start started, which Retire waits for.
	work       sync.WaitGroup
	reconciler *reconcile.Reconciler
	ready      atomic.Bool
	log        *slog.Logger
	version    string
	// pruned are the topics the anytx retention prunes (anytx's own that
	// OVERLAY_ANYTX_KEEP_TOPICS names).
	pruned []string
	// guard recovers and reports panics (internal/safe).
	guard *safe.Guard
}

// New builds a host whose modules read the process environment. It opens
// storage; Close releases it.
func New(ctx context.Context, cfg *config.Config, version string, log *slog.Logger) (*Host, error) {
	return NewFrom(ctx, cfg, os.Getenv, version, log)
}

// NewFrom is New with the modules' settings read through getenv: the
// settings source a reload reads again (config.Source).
func NewFrom(ctx context.Context, cfg *config.Config, getenv func(string) string, version string, log *slog.Logger) (*Host, error) {
	m := metrics.New(cfg.Topics)
	m.BuildInfo.WithLabelValues(version, "go-overlay-services+lightwebinc-verifier",
		depVersion("github.com/bsv-blockchain/go-overlay-services"),
		depVersion("github.com/bsv-blockchain/go-sdk"),
		depVersion("github.com/lightwebinc/overlay-bridge"), cfg.SigVerifier).Set(1)

	trk := tracker.NewBridge(cfg.ChainTrackerURL)

	octx, cancel := context.WithTimeout(ctx, 60*time.Second)
	st, err := store.Open(octx, store.Config{
		IndexURL: cfg.IndexURL, BlobsURL: cfg.BlobsURL, WALSync: cfg.WALSync, BlobFsync: cfg.BlobFsync,
		CacheMB: cfg.StoreCacheMB, Network: string(cfg.Network), Genesis: cfg.GenesisHash, Metrics: m, Log: log,
	})
	cancel()
	if err != nil {
		return nil, err
	}
	// The start: the modules' restore builds their state from the rows; a
	// torn blob it meets is left out and repaired once it is done, before
	// the engine serves (pkg/store torn.go).
	st.BeginStartup()
	h, err := build(cfg, getenv, m, trk, st, log)
	if err != nil {
		return nil, errors.Join(err, st.Close())
	}
	if n, err := st.EndStartup(context.Background()); err != nil {
		h.Retire(10 * time.Second)
		return nil, errors.Join(fmt.Errorf("%w: %w", ErrAssert, err), st.Close())
	} else if n > 0 {
		log.Warn("torn blobs repaired at start", "blobs", n)
	}
	h.version = version
	return h, nil
}

// The store says what a torn blob's repair lets in again (pkg/module
// refuses a storage that cannot).
var _ module.Readmitter = (*store.Store)(nil)

func build(cfg *config.Config, getenv func(string) string, m *metrics.Metrics, trk *tracker.Bridge, st *store.Store, log *slog.Logger) (*Host, error) {
	return buildReusing(cfg, getenv, m, trk, st, log, nil)
}

// buildReusing builds a host, keeping the module instances in keep (by name)
// as they are: their managers, their lookups with their live indexes, and
// their background work. Only the other modules are built and restored. A
// host that fails to build stops what it built, never what it was handed.
func buildReusing(cfg *config.Config, getenv func(string) string, m *metrics.Metrics, trk *tracker.Bridge, st *store.Store, log *slog.Logger, keep map[string]*module.Instance) (_ *Host, err error) {
	guard := &safe.Guard{Log: log, Panics: m.Panics, Failed: m.ModuleFailed}
	mh := module.Host{Topics: cfg.Topics, Storage: st, Registerer: m.Reg, Log: log, Getenv: getenv, Guard: guard}
	insts := make([]*module.Instance, 0, len(cfg.Modules))
	defer func() {
		if err != nil {
			for _, inst := range insts {
				if inst.Fresh {
					inst.BG.Stop(10 * time.Second)
				}
			}
		}
	}()
	for _, name := range cfg.Modules {
		if inst := keep[name]; inst != nil {
			inst.Fresh = false // restored once, at its first host
			insts = append(insts, inst)
			continue
		}
		inst, err := module.Build(name, mh)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrAssert, err)
		}
		insts = append(insts, inst)
	}
	mounted, err := module.Merge(insts, mh, m)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrAssert, err)
	}
	for _, inst := range insts {
		log.Info("mounted", "module", inst.Name, "topics", len(inst.Module.Topics), "kept", !inst.Fresh)
	}
	m.PresetModules(cfg.Modules)
	// A lookup service that keeps its own index rebuilds it from the
	// unspent rows before the engine serves (the TypeScript host's restore).
	t0 := time.Now()
	restored, err := mounted.Restore(context.Background(), mh) // fresh instances only
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrAssert, err)
	}
	for name, n := range restored {
		log.Info("restored", "lookup", name, "outputs", n, "topics", len(mounted.RestoreTopics[name]))
	}
	if len(restored) > 0 {
		log.Info("module restore done", "lookups", len(restored), "took", time.Since(t0).Round(time.Millisecond))
	}
	// A module that took a change of settings in place (Instance.Changed)
	// applies it now: after the merge held, before the engine serves.
	t1 := time.Now()
	changed, err := mounted.ApplyChanges(context.Background(), mh)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrAssert, err)
	}
	for name, n := range changed {
		log.Info("changed in place", "module", name, "indexed", n, "took", time.Since(t1).Round(time.Millisecond))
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
		// never broadcasts.
	})
	pipe := &pipeline.Pipeline{
		Engine: eng, Tracker: trk, Network: cfg.Network, Finality: cfg.Finality,
		VerifyTimeout: cfg.VerifyTimeout, MinFeeSatPerKB: cfg.MinFeeSatPerKB,
		Metrics: m, Log: log, Modules: mounted.Owner, Prechecks: mounted.Prechecks, Guard: guard,
	}
	eng.Verifier = pipe.EngineVerifier

	// The tracker is injected and non-nil; nothing propagates. The store
	// is the plain interface, so the engine takes its
	// ordinary path (a duplicate answers empty arrays, as the TypeScript
	// host does), never persistence-v1.
	switch {
	case eng.ChainTracker == nil:
		return nil, fmt.Errorf("%w: engine has no chain tracker", ErrAssert)
	case eng.Verifier == nil:
		return nil, fmt.Errorf("%w: engine has no verifier", ErrAssert)
	case engine.GetAdmissionStorage(eng.Storage) != nil:
		return nil, fmt.Errorf("%w: storage advertises %s; this host runs the engine's ordinary path", ErrAssert, engine.AdmissionStorageProtocol)
	case eng.Advertiser != nil || eng.Broadcaster != nil:
		return nil, fmt.Errorf("%w: an advertiser or broadcaster is configured; this host never propagates", ErrAssert)
	}
	h := &Host{Engine: eng, Store: st, Pipeline: pipe, Metrics: m, Tracker: trk, cfg: cfg, getenv: getenv, log: log, insts: insts, guard: guard}
	h.pruned = prunedTopics(cfg, mounted.Owner, log)
	m.PresetPrune(h.pruned)
	if len(cfg.StateDirs) > 0 {
		log.Info("module state in checkpoints", "dirs", cfg.StateDirs)
	}
	h.reconciler = &reconcile.Reconciler{Headers: trk, Storage: st, Topics: cfg.Topics, Depth: cfg.ReconcileDepth,
		Every: cfg.ReconcileEvery, Metrics: m, Log: log}

	// GASP catch-up: every carried topic but the replay-only ones, pulled
	// from the configured peers and served to the allowed callers.
	gaspTopics, replay := catchup.Topics(cfg.Topics)
	for t, rule := range replay {
		log.Info("GASP never carries this topic: caught up by its application's replay", "topic", t, "rule", rule)
	}
	perSec := cfg.GASPServePerSec
	if perSec <= 0 {
		perSec = 2000 // OVERLAY_GASP_SERVE_PER_SEC's default
	}
	budget, err := termsroute.NewHandshakeBudget(termsroute.BudgetConfig{
		PerSec: float64(2 * perSec), Burst: 4 * perSec, PerAddressPerSec: float64(perSec), AddressBurst: 2 * perSec,
	}, nil)
	if err != nil {
		return nil, fmt.Errorf("%w: GASP request budget: %w", ErrAssert, err)
	}
	m.PresetGASP(cfg.GASPPeers, gaspTopics)
	log.Info("GASP topics", "carried", len(gaspTopics), "replay_only", len(replay), "allow", cfg.GASPAllow)
	// Ordered replay: each replay-only topic whose module is a
	// replayer is repaired by it, from the same peers on the same schedule.
	replayers := map[string]bmodule.Replayer{}
	var replayed []string
	for t := range replay {
		r := mounted.Replayers[t]
		switch {
		case !cfg.Replay:
			log.Info("ordered replay is off (OVERLAY_REPLAY): repaired only by the application's own fill", "topic", t)
		case r == nil:
			log.Info("no replayer in the module that manages this topic: repaired only by the application's own fill", "topic", t, "module", mounted.Owner[t])
		default:
			replayers[t] = r
			replayed = append(replayed, t)
		}
	}
	sort.Strings(replayed)
	if len(cfg.GASPPeers) > 0 {
		m.PresetReplay(cfg.GASPPeers, replayed)
	}
	log.Info("replay topics", "replayed", len(replayed), "questions_per_call", cfg.ReplayQuestions, "objects_per_call", cfg.ReplayObjects,
		"questions_per_round", cfg.ReplayRoundQuestions)
	if cfg.CatchupHold && cfg.GASPShedURL != "" && len(cfg.GASPPeers) > 0 {
		h.Gate = catchup.NewGate(catchup.GateOptions{URL: cfg.GASPShedURL, Fill: cfg.CatchupHoldFill,
			MaxHold: cfg.CatchupHoldMax, Poll: cfg.CatchupHoldPoll, Metrics: m, Log: log})
		log.Info("catch-up hold: catch-up admissions wait while the bridge sheds or its engine queue fills",
			"url", cfg.GASPShedURL, "fill", cfg.CatchupHoldFill, "max", cfg.CatchupHoldMax, "poll", cfg.CatchupHoldPoll)
	}
	h.Syncer = catchup.NewSyncer(catchup.Options{
		Peers: cfg.GASPPeers, Topics: gaspTopics, Interval: cfg.GASPInterval, Concurrency: cfg.GASPConcurrency,
		RoundPerPeer: cfg.GASPRoundPerPeer, RoundBudget: cfg.GASPRoundBudget, PeerFailures: cfg.GASPPeerFailures,
		Store: st, Held: st.Transaction, Submit: pipe, Client: catchup.NewClient(30 * time.Second),
		Ready: h.ready.Load, Metrics: m, Log: log,
		Replay: replayers, ReplayQuestions: cfg.ReplayQuestions, ReplayObjects: cfg.ReplayObjects, ReplayRoundQuestions: cfg.ReplayRoundQuestions,
		Horizon: h.horizon, Gate: h.Gate, Guard: guard,
	})
	m.Reg.MustRegister(h.Syncer)
	defer func() {
		if err != nil {
			// A failed build must not leave its collector behind: the next
			// build (a reload's rollback) registers its own.
			m.Reg.Unregister(h.Syncer)
		}
	}()
	// The bridge's SPV marker (internal/bridgetrust): honored on POST
	// /submit only, never on catch-up or replay, which call Submit.
	trust, err := bridgetrust.Load(cfg.TrustBridgeVerify, cfg.BridgeMarkerKeyFile)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrAssert, err)
	}
	log.Info("bridge SPV marker", "trusted", trust.Enabled())
	deps := httpapi.Deps{
		Submit: pipe, Lookup: eng, Topics: cfg.Topics, Ready: h.ready.Load, Metrics: m, Log: log, Trust: trust,
		Guard:         guard,
		Budget:        httpapi.NewSubmitBudget(httpapi.SubmitBudgetConfig{PerSec: cfg.SubmitPerSec, BytesPerSec: cfg.SubmitBytesPerSec}),
		TopicManagers: eng.ListTopicManagers,
		HostEvidence: func() (any, bool) {
			f := h.onEvidence.Load()
			if f == nil {
				return nil, false
			}
			return (*f)()
		},
		Dynamic: topicsHook{h},
		Reload: func(ctx context.Context) (any, error) {
			f := h.onReload.Load()
			if f == nil {
				return nil, errors.New("this host is not served by a reloader")
			}
			return (*f)(ctx)
		},
		GASP: &catchup.Server{Engine: eng, Store: st, Carried: cfg.Topics, Topics: gaspTopics, Allow: cfg.GASPAllow,
			Budget: budget, Metrics: m, Log: log},
	}
	if cfg.BackupDir != "" {
		deps.Checkpoint = func(ctx context.Context, name string, blobs bool) (any, error) { return h.Checkpoint(ctx, name, blobs) }
	}
	deps.GC = func(ctx context.Context, dryRun, rowless bool) (any, bool, error) {
		res, ok, err := h.Store.TryGC(ctx, store.GCOptions{DryRun: dryRun, Rowless: rowless})
		if ok {
			h.log.Info("store gc", "dry_run", dryRun, "rowless", rowless, "dropped", res.Dropped, "rowless_txs", res.RowlessTxs,
				"unreferenced", res.Unreferenced, "meta", res.Metas, "temp", res.Temp, "took_ms", res.TookMS, "err", err)
		}
		return res, ok, err
	}
	deps.Prune = func(ctx context.Context, dryRun bool, keep time.Duration) (any, bool, error) {
		if len(h.pruned) == 0 || cfg.AnytxKeep <= 0 {
			return nil, true, errors.New("the anytx retention is off: no topic anytx manages matches OVERLAY_ANYTX_KEEP_TOPICS, or OVERLAY_ANYTX_KEEP_HOURS is 0")
		}
		o := h.pruneOptions(dryRun)
		if keep > 0 {
			o.Keep = keep
		}
		res, ok, err := h.Store.TryPrune(ctx, o)
		if ok {
			h.log.Info("anytx retention (asked)", "dry_run", dryRun, "keep", o.Keep, "topics", res.Topics, "transactions", res.Transactions,
				"blobs", res.Blobs, "bytes", res.BlobBytes, "took_ms", res.TookMS, "err", err)
		}
		return res, ok, err
	}
	deps.Stats = func(ctx context.Context, files bool) (any, error) { return h.Store.Stats(ctx, files) }
	h.Handler = httpapi.Handler(deps)
	return h, nil
}

// prunedTopics are the carried topics the anytx retention prunes: those
// anytx manages that a glob of OVERLAY_ANYTX_KEEP_TOPICS names. A topic it
// names that another module manages is left to that module's retention.
func prunedTopics(cfg *config.Config, owner map[string]string, log *slog.Logger) []string {
	if cfg.AnytxKeep <= 0 || len(cfg.AnytxKeepTopics) == 0 {
		return nil
	}
	var out []string
	for _, t := range cfg.Topics {
		matched := false
		for _, g := range cfg.AnytxKeepTopics {
			if ok, _ := path.Match(g, t); ok {
				matched = true
				break
			}
		}
		switch {
		case !matched:
		case owner[t] != "anytx":
			log.Info("anytx retention: topic left to its module's own retention", "topic", t, "module", owner[t])
		default:
			out = append(out, t)
		}
	}
	if len(out) > 0 {
		log.Info("anytx retention", "topics", out, "keep", cfg.AnytxKeep, "every", cfg.AnytxPruneEvery)
	}
	return out
}

func (h *Host) pruneOptions(dryRun bool) store.PruneOptions {
	return store.PruneOptions{Topics: h.pruned, Keep: h.cfg.AnytxKeep, DryRun: dryRun}
}

// horizon is the oldest score worth pulling on a topic: the anytx
// retention's cut on a pruned topic, none elsewhere.
func (h *Host) horizon(topic string) float64 {
	if h.cfg.AnytxKeep <= 0 || !slices.Contains(h.pruned, topic) {
		return 0
	}
	return float64(time.Now().Add(-h.cfg.AnytxKeep).UnixMicro())
}

// Checkpoint writes a checkpoint under the configured backup directory as
// <dir>/<name> (name is one path component): the index and every module
// state directory at one instant, admissions held for it, and with blobs
// the blob snapshot.
func (h *Host) Checkpoint(ctx context.Context, name string, blobs bool) (store.CheckpointResult, error) {
	if h.cfg.BackupDir == "" {
		return store.CheckpointResult{}, errors.New("no backup directory configured (OVERLAY_STORE_BACKUP_DIR)")
	}
	if name == "" || name != filepath.Base(name) || strings.HasPrefix(name, ".") {
		return store.CheckpointResult{}, fmt.Errorf("checkpoint name %q must be a single path component", name)
	}
	dir := filepath.Join(h.cfg.BackupDir, name)
	res, err := h.Store.Checkpoint(ctx, dir, store.CheckpointOptions{Blobs: blobs, States: h.cfg.StateDirs, Hold: h.Pipeline.Hold, Version: h.version})
	if err != nil {
		return res, err
	}
	h.log.Info("checkpoint written", "dir", dir, "pause_ms", res.PauseMS, "took_ms", res.TookMS, "states", len(res.States), "blob_files", res.BlobFiles)
	return res, nil
}

// Start runs readiness probing, root reconciliation, retention and GASP
// catch-up until ctx ends.
func (h *Host) Start(ctx context.Context) {
	ctx, h.stop = context.WithCancel(ctx)
	h.Probe(ctx)
	h.spawn(ctx, "probe", func() {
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
	})
	h.spawn(ctx, "reconcile", func() { h.reconciler.Run(ctx) })
	h.spawn(ctx, "retention", func() { h.Store.RunRetention(ctx, h.Tracker, h.cfg.RetentionBlocks, h.cfg.RetentionEvery, h.log) })
	h.spawn(ctx, "prune", func() { h.Store.RunPrune(ctx, h.pruneOptions(false), h.cfg.AnytxPruneEvery, h.log) })
	if len(h.cfg.GASPPeers) > 0 {
		// Not waited for by Retire: its submissions wait at the held door and
		// end (unavailable) once the reload releases it, refused before the
		// engine, so a module kept by the next host is never notified by this
		// one's engine; nothing of it touches the storage outside that door.
		go h.guard.Loop(ctx, safe.Host, "gasp", func() { h.Syncer.Run(ctx) })
		if h.cfg.GASPShedURL != "" {
			w := &catchup.ShedWatch{URL: h.cfg.GASPShedURL, Every: 10 * time.Second, Log: h.log}
			h.spawn(ctx, "shed_watch", func() { w.Run(ctx, h.Syncer.Trigger) })
		}
		if h.Gate != nil {
			h.spawn(ctx, "catchup_hold", func() { h.Gate.Run(ctx) })
		}
	}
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

// spawn runs fn, a loop that returns when ctx ends, as part of what Start
// started, which Retire waits for. A panic in fn is recovered, logged and
// counted under where, and fn runs again after a growing wait (safe.Guard
// Loop): the loop misses ticks, the host and its modules go on.
func (h *Host) spawn(ctx context.Context, where string, fn func()) {
	h.work.Add(1)
	go func() {
		defer h.work.Done()
		h.guard.Loop(ctx, safe.Host, where, fn)
	}()
}

// SetEvidence serves GET /hostEvidence from f; until it is called the
// route answers 404.
func (h *Host) SetEvidence(f func() (any, bool)) { h.onEvidence.Store(&f) }

// TopicNames are the topics the engine carries now, as GET
// /listTopicManagers lists them, sorted.
func (h *Host) TopicNames() []string {
	list := h.Engine.ListTopicManagers()
	out := make([]string, 0, len(list))
	for n := range list {
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}

// Config is the configuration the host was built on.
func (h *Host) Config() *config.Config { return h.cfg }

// Retire stops this host's work without closing the storage, for a reload
// that builds the next host on the same storage: what Start started, and
// the modules' background work (at most wait; their rows journals close).
// Its pipeline should be held by the caller, so nothing is admitted
// meanwhile. It reports whether the modules stopped in time.
func (h *Host) Retire(wait time.Duration) bool { return h.RetireKeeping(wait, nil) }

// RetireKeeping is Retire leaving the module instances in keep running, for
// a reload that hands them to the next host: only the others' background
// work stops.
func (h *Host) RetireKeeping(wait time.Duration, keep map[string]*module.Instance) bool {
	if h.stop != nil {
		h.stop()
	}
	deadline := time.Now().Add(wait)
	ok := true
	for _, inst := range h.insts {
		if keep[inst.Name] == nil && !inst.BG.Stop(time.Until(deadline)) {
			ok = false
		}
	}
	// What Start started (retention, prune, reconcile) works on the storage
	// the next host shares: wait for it, within the same bound.
	done := make(chan struct{})
	go func() { h.work.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Until(deadline)):
		ok = false
	}
	h.Metrics.Reg.Unregister(h.Syncer)
	h.ready.Store(false)
	return ok
}

// Close stops the modules' background work, waiting for it (at most 10 s)
// so that none of it reaches the storage after, and releases storage.
func (h *Host) Close(context.Context) error {
	if h.stop != nil {
		h.stop()
	}
	deadline := time.Now().Add(10 * time.Second)
	for _, inst := range h.insts {
		if !inst.BG.Stop(time.Until(deadline)) {
			h.log.Warn("a module's background work did not stop within 10 s; closing storage", "module", inst.Name)
		}
	}
	return h.Store.Close()
}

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

// topicsHook serves /admin/topics through the Reloader serving the host.
type topicsHook struct{ h *Host }

func (t topicsHook) admin() (httpapi.TopicsAdmin, error) {
	a := t.h.onTopics.Load()
	if a == nil {
		return nil, errors.New("this host is not served by a reloader")
	}
	return *a, nil
}

func (t topicsHook) List() any {
	a, err := t.admin()
	if err != nil {
		return map[string]string{"error": err.Error()}
	}
	return a.List()
}

func (t topicsHook) Put(ctx context.Context, ask httpapi.TopicsAsk) (any, error) {
	a, err := t.admin()
	if err != nil {
		return nil, err
	}
	return a.Put(ctx, ask)
}

func (t topicsHook) Delete(ctx context.Context, id string) (any, error) {
	a, err := t.admin()
	if err != nil {
		return nil, err
	}
	return a.Delete(ctx, id)
}

// Instances are the module instances this host mounted.
func (h *Host) Instances() []*module.Instance { return h.insts }

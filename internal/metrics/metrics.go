// Package metrics is the host's Prometheus registry: the admission stage
// histogram, the per-object work histograms, CPU attribution
// and the submit/lookup counters, all under the overlay_go_ prefix.
//
// Every labelled series with a bounded label set is created at zero at
// startup. A counter that is absent until its first event matches nothing in
// a rate() and reads exactly like a healthy host, which is the silent failure
// an alert on it exists to catch.
package metrics

import (
	"context"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

// Namespace is the metric-name prefix of every family this host emits.
const Namespace = "overlay_go"

// Stage is one step of an admission, a label value of
// overlay_go_admission_stage_seconds.
type Stage int

// The stages, in the order an admission runs them.
const (
	StageParse   Stage = iota // BEEF bytes to a transaction graph
	StageMerkle               // merkle roots and the tip, asked of the chain tracker
	StageScripts              // everything else SPV does: scripts, amounts, structure
	StageFee                  // the subject's fee against the configured floor
	StageLock                 // waiting for the submission's topic locks
	StageAdmit                // topic managers' IdentifyAdmissibleOutputs, all topics
	StagePayload              // the BEEF blob write
	StageCommit               // the index writes
	StageNotify               // lookup services told of admitted and spent outputs
	nStages
)

var stageNames = [nStages]string{"parse", "merkle", "scripts", "fee", "lock", "admit", "payload", "commit", "notify"}

// Module label values beside the mounted module names: a submission whose
// topics belong to more than one module, and one with no mounted owner (a
// host never answers one, so a series under it is a bug).
const (
	ModuleMulti = "multi"
	ModuleNone  = "none"
)

func (s Stage) String() string { return stageNames[s] }

// Submit results, the label values of overlay_go_submits_total.
const (
	ResultOK          = "ok"          // the engine answered a STEAK
	ResultMalformed   = "malformed"   // bad header, body or BEEF: the client's fault
	ResultRefused     = "refused"     // SPV, the fee floor or a topic manager refused the object
	ResultUnavailable = "unavailable" // SPV could not reach a verdict (tracker, not yet, deadline)
	ResultPending     = "pending"     // a topic manager cannot take the object yet (pkg/module Deferral)
	ResultError       = "error"       // the engine or storage failed
)

var submitResults = []string{ResultOK, ResultMalformed, ResultRefused, ResultUnavailable, ResultPending, ResultError}

// BridgeMarkerResults are the result label values of
// overlay_go_bridge_marker_total (internal/bridgetrust's Results).
var BridgeMarkerResults = []string{"accepted", "disabled", "not_loopback", "bad_mac"}

// Seconds from 25 us to 10 s: the SPV target is under 1 ms, and a commit on a
// loaded disk can take seconds.
var stageBuckets = []float64{0.000025, 0.00005, 0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

// Metrics holds every family. Create it with New.
type Metrics struct {
	// Reloads counts reloads of the topic settings by result (ok,
	// unchanged, rolled_back, error); ReloadHeld is how long the last that
	// changed something held admissions.
	Reloads    *prometheus.CounterVec
	ReloadHeld prometheus.Gauge
	Reg        *prometheus.Registry

	Submits       *prometheus.CounterVec
	TopicSubmits  *prometheus.CounterVec
	Admissions    *prometheus.CounterVec
	TopicFailures *prometheus.CounterVec
	Lookups       *prometheus.CounterVec
	Verify        *prometheus.CounterVec
	// BridgeMarker counts overlay-bridge SPV markers by how they were
	// judged (internal/bridgetrust); accepted = scripts skipped.
	BridgeMarker *prometheus.CounterVec

	Stage     *prometheus.HistogramVec
	Admission *prometheus.HistogramVec

	ObjectTransactions prometheus.Histogram
	ObjectInputs       prometheus.Histogram
	ObjectDepth        prometheus.Histogram

	Ready        prometheus.Gauge
	ReconcileTip prometheus.Gauge
	Reconciles   *prometheus.CounterVec
	BuildInfo    *prometheus.GaugeVec
	Duplicates   *prometheus.CounterVec

	// Storage (pkg/store).
	StoreInfo     *prometheus.GaugeVec
	StoreOps      *prometheus.HistogramVec
	StoreWALSyncs prometheus.Counter
	StoreWALSync  prometheus.Histogram
	// StoreBlobTorn counts torn blobs (pkg/store torn.go) by reason and
	// result (repaired, or skipped by a read).
	StoreBlobTorn       *prometheus.CounterVec
	RetentionRuns       *prometheus.CounterVec
	RetentionRun        prometheus.Histogram
	RetentionUnlinked   prometheus.Counter
	RetentionBytes      prometheus.Counter
	RetentionCandidates prometheus.Gauge
	Checkpoints         *prometheus.CounterVec
	// CheckpointPause is how long a checkpoint held admissions and every
	// index write (the index copy and the state files' links).
	CheckpointPause prometheus.Histogram
	// Prune is the anytx retention (pkg/store prune.go); PresetPrune
	// creates the per-topic series once the pruned topics are known.
	PruneRuns         *prometheus.CounterVec
	PruneRun          prometheus.Histogram
	PrunedOutputs     *prometheus.CounterVec
	PrunedApplied     *prometheus.CounterVec
	PrunedTxs         prometheus.Counter
	PrunedBlobBytes   prometheus.Counter
	PruneOldestSecond *prometheus.GaugeVec
	// GC (pkg/store gc.go).
	GCRuns    *prometheus.CounterVec
	GCRemoved *prometheus.CounterVec
	GCBytes   *prometheus.CounterVec

	// GASP catch-up (internal/catchup). PresetGASP creates the per-peer and
	// per-topic series once the peers and the topics GASP carries are known.
	GASPSyncs   *prometheus.CounterVec
	GASPObjects *prometheus.CounterVec
	GASPNodes   *prometheus.CounterVec
	GASPServed  *prometheus.CounterVec
	GASPSync    prometheus.Histogram
	GASPPeers   prometheus.Gauge

	// Ordered replay (internal/catchup): the topics GASP never
	// carries, repaired by their module's replayer from the same peers.
	// PresetReplay creates the series once the peers and topics are known.
	ReplayRounds    *prometheus.CounterVec
	ReplayObjects   *prometheus.CounterVec
	ReplayQuestions *prometheus.CounterVec
	ReplayGaps      *prometheus.GaugeVec
	ReplayRound     prometheus.Histogram
	ReplayTopics    prometheus.Gauge
	// A catch-up round as a whole (internal/catchup round.go): its GASP
	// part and its replay part, the requests it asked its peers, those in
	// flight now, and the peers it set aside.
	CatchupRound         *prometheus.HistogramVec
	CatchupRoundRequests *prometheus.HistogramVec
	CatchupRequests      *prometheus.CounterVec
	CatchupInFlight      prometheus.Gauge
	CatchupSetAside      *prometheus.CounterVec

	// Catch-up hold (internal/catchup gate.go): catch-up's admissions wait
	// while this host's bridge sheds or its engine queue fills.
	CatchupHoldState        prometheus.Gauge
	CatchupHeld             *prometheus.CounterVec
	CatchupHeldSeconds      *prometheus.CounterVec
	CatchupHoldMaxed        prometheus.Counter
	CatchupHoldSignalErrors prometheus.Counter
	CatchupBridgeFill       prometheus.Gauge

	// Panics counts panics the host recovered (internal/safe), by the
	// module they came from (host: the host's own code) and where;
	// ModuleFailed is 1 for a module whose background work ended in one.
	Panics       *prometheus.CounterVec
	ModuleFailed *prometheus.GaugeVec
	// SubmitLimited counts POST /submit requests refused by the per-client
	// budget (internal/httpapi SubmitBudget), by the budget that refused.
	SubmitLimited *prometheus.CounterVec
}

// PanicHostWheres are the where label values of overlay_go_panics_total
// under module="host": the HTTP routes and the host's own loops.
var PanicHostWheres = []string{"http", "probe", "reconcile", "retention", "prune", "gasp", "replay", "shed_watch", "catchup_hold"}

// PanicModuleWheres are its where values under a module's name: the
// module's factory, restore, change in place, background work, topic
// managers, lookups, notifications and replayer.
var PanicModuleWheres = []string{"build", "restore", "change", "background", "manager", "precheck", "lookup", "notify", "replay"}

// SubmitBudgets are the budget label values of
// overlay_go_submit_limited_total.
var SubmitBudgets = []string{"requests", "bytes"}

// GASP results: the result label values of overlay_go_gasp_syncs_total,
// overlay_go_gasp_objects_total and overlay_go_gasp_served_total.
var (
	GASPSyncResults   = []string{"ok", "incomplete", "peer-error", "error"}
	GASPObjectResults = []string{"admitted", "duplicate", "refused", "retry", "failed", "skipped", "expired"}
	GASPRoutes        = []string{"sync", "node"}
	GASPServedResults = []string{"ok", "malformed", "unknown-topic", "replay-only", "not-found", "forbidden", "limited", "error"}
)

// CatchupRequestResults are the result label values of
// overlay_go_catchup_requests_total.
var CatchupRequestResults = []string{"ok", "failed", "set-aside"}

// Replay results: the result label values of overlay_go_replay_rounds_total,
// overlay_go_replay_objects_total and overlay_go_replay_questions_total.
var (
	ReplayRoundResults    = []string{"ok", "incomplete", "peer-error", "error"}
	ReplayObjectResults   = []string{"admitted", "duplicate", "refused", "retry", "failed", "waiting", "skipped"}
	ReplayQuestionResults = []string{"ok", "refused"}
	// CatchupKinds label overlay_go_catchup_held_total and _seconds_total.
	CatchupKinds = []string{"gasp", "replay"}
)

// GCClasses are the class label values of overlay_go_store_gc_removed_total.
var GCClasses = []string{"dropped", "rowless", "unreferenced", "meta", "temp"}

// Store operation names, the op label of overlay_go_store_op_seconds.
var storeOps = []string{"blob_put", "blob_get", "insert", "get", "by_txid", "scan", "delete", "spend", "consumed_by",
	"update_beef", "block_height", "applied", "applied_exists", "reconcile", "checkpoint"}

// New builds the registry. topics are the topics the host carries, so their
// per-topic series exist at zero from the start.
func New(topics []string) *Metrics {
	reg := prometheus.NewRegistry()
	m := &Metrics{Reg: reg}
	f := func(c prometheus.Collector) { reg.MustRegister(c) }

	m.Submits = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: Namespace, Name: "submits_total",
		Help: "BRC-22 submissions by outcome (ok, malformed, refused, unavailable, pending, error)."}, []string{"result"})
	m.TopicSubmits = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: Namespace, Name: "topic_submits_total",
		Help: "Topics named by submissions the engine answered. Not admissions: a duplicate admits nothing."}, []string{"topic"})
	m.Admissions = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: Namespace, Name: "admissions_total",
		Help: "Outputs admitted, per topic, as the returned STEAK states them."}, []string{"topic"})
	m.TopicFailures = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: Namespace, Name: "topic_failures_total",
		Help: "Topic manager errors, per topic. The error text is logged, never labelled."}, []string{"topic"})
	m.Lookups = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: Namespace, Name: "lookups_total",
		Help: "BRC-24 lookups by outcome (ok, malformed, error)."}, []string{"result"})
	m.Verify = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: Namespace, Name: "verify_total",
		Help: "SPV verdicts of overlay-bridge pkg/spv, by result and bounded reason."}, []string{"result", "reason"})
	m.BridgeMarker = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: Namespace, Name: "bridge_marker_total",
		Help: "overlay-bridge SPV trust markers on POST /submit, by result: accepted (loopback, trust on, the HMAC over the body checks: the object's scripts are skipped, every other check runs), disabled (trust off: verified in full), not_loopback, bad_mac (verified in full)."}, []string{"result"})
	m.Stage = prometheus.NewHistogramVec(prometheus.HistogramOpts{Namespace: Namespace, Name: "admission_stage_seconds",
		Help: "Time per admission stage, per object (parse, merkle, scripts, fee, lock, admit, payload, commit, notify), by the module that mounts the submission's topics (multi: topics of several modules).", Buckets: stageBuckets}, []string{"stage", "module"})
	m.Admission = prometheus.NewHistogramVec(prometheus.HistogramOpts{Namespace: Namespace, Name: "admission_seconds",
		Help: "One submission end to end inside the host, by result and by the module that mounts its topics (multi: topics of several modules).", Buckets: stageBuckets}, []string{"result", "module"})
	m.ObjectTransactions = prometheus.NewHistogram(prometheus.HistogramOpts{Namespace: Namespace, Name: "object_transactions",
		Help: "Transactions per verified object.", Buckets: prometheus.ExponentialBuckets(1, 2, 12)})
	m.ObjectInputs = prometheus.NewHistogram(prometheus.HistogramOpts{Namespace: Namespace, Name: "object_script_inputs",
		Help: "Input scripts executed per verified object (inputs of its unproven transactions).", Buckets: prometheus.ExponentialBuckets(1, 2, 14)})
	m.ObjectDepth = prometheus.NewHistogram(prometheus.HistogramOpts{Namespace: Namespace, Name: "object_ancestor_depth",
		Help: "Longest chain of unproven ancestors below the subject (0 = no unproven ancestor).", Buckets: []float64{0, 1, 2, 3, 4, 6, 8, 12, 16, 24, 32, 64, 128}})
	m.Ready = prometheus.NewGauge(prometheus.GaugeOpts{Namespace: Namespace, Name: "ready",
		Help: "1 while storage and the chain tracker both answer."})
	m.ReconcileTip = prometheus.NewGauge(prometheus.GaugeOpts{Namespace: Namespace, Name: "reconcile_tip_height",
		Help: "Highest header height whose root was reconciled into storage."})
	m.Reconciles = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: Namespace, Name: "reconcile_heights_total",
		Help: "ReconcileMerkleRoot calls per height and topic, by result (ok, unknown, error)."}, []string{"result"})
	m.Duplicates = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: Namespace, Name: "duplicates_total",
		Help: "Submissions of a transaction a topic already held, per topic. Answered with empty arrays; not counted as admissions."}, []string{"topic"})
	m.BuildInfo = prometheus.NewGaugeVec(prometheus.GaugeOpts{Namespace: Namespace, Name: "build_info",
		Help: "Always 1; the labels say what this binary is and links, and which ECDSA verifier it runs (sig_verifier: decred or sdk, OVERLAY_SIG_VERIFIER)."}, []string{"version", "engine", "engine_version", "go_sdk", "bridge_spv", "sig_verifier"})

	m.StoreInfo = prometheus.NewGaugeVec(prometheus.GaugeOpts{Namespace: Namespace, Name: "store_info",
		Help: "Always 1; the labels name the index and blob backends the store opened."}, []string{"index", "blobs"})
	m.StoreOps = prometheus.NewHistogramVec(prometheus.HistogramOpts{Namespace: Namespace, Name: "store_op_seconds",
		Help: "Time per storage operation, by op (blob_put, insert, get, scan, spend, reconcile, checkpoint ...).", Buckets: stageBuckets}, []string{"op"})
	m.StoreWALSyncs = prometheus.NewCounter(prometheus.CounterOpts{Namespace: Namespace, Name: "store_wal_syncs_total",
		Help: "Write-ahead log syncs (one per timer tick that followed a write, or one per batch when the timer is 0)."})
	m.StoreWALSync = prometheus.NewHistogram(prometheus.HistogramOpts{Namespace: Namespace, Name: "store_wal_sync_seconds",
		Help: "Time of one write-ahead log sync.", Buckets: stageBuckets})
	m.StoreBlobTorn = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: Namespace, Name: "store_blob_torn_total",
		Help: "Torn blobs (not the BEEF of their transaction), by reason (empty, zeros, short: a power loss with OVERLAY_STORE_BLOB_FSYNC off; unparseable: never repaired; absent: store check -repair) and result (repaired at start or by store check -repair; skipped: a read that met one and served nothing of it)."}, []string{"reason", "result"})
	m.RetentionRuns = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: Namespace, Name: "store_retention_runs_total",
		Help: "Retention passes, by result (ok, error)."}, []string{"result"})
	m.RetentionRun = prometheus.NewHistogram(prometheus.HistogramOpts{Namespace: Namespace, Name: "store_retention_run_seconds",
		Help: "Time of one retention pass.", Buckets: prometheus.ExponentialBuckets(0.001, 4, 10)})
	m.RetentionUnlinked = prometheus.NewCounter(prometheus.CounterOpts{Namespace: Namespace, Name: "store_retention_blobs_unlinked_total",
		Help: "BEEF blobs unlinked by retention: every output of the transaction spent and proven at least N blocks ago. Index rows stay."})
	m.RetentionBytes = prometheus.NewCounter(prometheus.CounterOpts{Namespace: Namespace, Name: "store_retention_bytes_unlinked_total",
		Help: "Bytes of BEEF unlinked by retention."})
	m.RetentionCandidates = prometheus.NewGauge(prometheus.GaugeOpts{Namespace: Namespace, Name: "store_retention_candidates",
		Help: "Transactions whose outputs are all spent and whose blob is still held, after the last pass (not yet proven deep enough, or retention off)."})
	m.Checkpoints = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: Namespace, Name: "store_checkpoints_total",
		Help: "Checkpoints (backups: the index, the module state directories and the blobs) written, by result (ok, error)."}, []string{"result"})
	m.CheckpointPause = prometheus.NewHistogram(prometheus.HistogramOpts{Namespace: Namespace, Name: "store_checkpoint_pause_seconds",
		Help: "How long one checkpoint held admissions and every other index write: in-flight admissions leaving the engine, the index copy and a link per module state file.", Buckets: stageBuckets})
	m.PruneRuns = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: Namespace, Name: "store_prune_runs_total",
		Help: "Passes of the anytx retention (OVERLAY_ANYTX_KEEP_HOURS), by result (ok, error)."}, []string{"result"})
	m.PruneRun = prometheus.NewHistogram(prometheus.HistogramOpts{Namespace: Namespace, Name: "store_prune_run_seconds",
		Help: "Time of one anytx retention pass, its pauses between batches included.", Buckets: prometheus.ExponentialBuckets(0.001, 4, 12)})
	m.PrunedOutputs = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: Namespace, Name: "store_pruned_outputs_total",
		Help: "Output rows the anytx retention removed, spent or not, by topic: admitted longer ago than the topic keeps them."}, []string{"topic"})
	m.PrunedApplied = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: Namespace, Name: "store_pruned_applied_total",
		Help: "Applied records the anytx retention removed, by topic: the transaction offered again is decided afresh."}, []string{"topic"})
	m.PrunedTxs = prometheus.NewCounter(prometheus.CounterOpts{Namespace: Namespace, Name: "store_pruned_transactions_total",
		Help: "Transactions the anytx retention forgot: no row and no applied record of them left in any topic, so their meta and blob went."})
	m.PrunedBlobBytes = prometheus.NewCounter(prometheus.CounterOpts{Namespace: Namespace, Name: "store_pruned_blob_bytes_total",
		Help: "Bytes of BEEF blobs the anytx retention removed."})
	m.PruneOldestSecond = prometheus.NewGaugeVec(prometheus.GaugeOpts{Namespace: Namespace, Name: "store_prune_oldest_seconds",
		Help: "Age of the oldest row a pruned topic holds after the last pass (0: none); held under the topic's keep while the retention keeps up."}, []string{"topic"})
	m.GCRuns = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: Namespace, Name: "store_gc_runs_total",
		Help: "store gc runs, by mode (dry-run, delete) and result (ok, error)."}, []string{"mode", "result"})
	m.GCRemoved = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: Namespace, Name: "store_gc_removed_total",
		Help: "What store gc removed, by class: dropped (a transaction no row or applied record refers to: meta and blob), rowless (the blob of one an applied record still names, with -rowless), unreferenced (a blob file no meta claims), meta (a blobless meta nothing refers to), temp (a temporary file a dead write left)."}, []string{"class"})
	m.GCBytes = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: Namespace, Name: "store_gc_bytes_total",
		Help: "Bytes store gc removed, by class."}, []string{"class"})

	m.GASPSyncs = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: Namespace, Name: "gasp_syncs_total",
		Help: "GASP pulls of one topic from one peer, by peer and result: ok (every output the peer listed since the cursor is held or decided, the cursor moved to the last), incomplete (an object got no verdict now; the cursor holds before it and the next round retries), peer-error (the peer's list could not be read), error (this host's cursor could not be read or written)."}, []string{"peer", "result"})
	m.GASPObjects = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: Namespace, Name: "gasp_objects_total",
		Help: "Missing transactions a GASP pull replayed through the admission path, by topic and result: admitted (at least one output admitted), duplicate (the topic already applied it), refused (a verdict: SPV, the fee floor, the BEEF, or the topic manager admitted nothing), retry (no verdict now: chain tracker, storage or the peer; not counted toward a skip), failed (an error that may not clear: the manager raised, the peer answered 4xx or a node that does not match), skipped (failed in consecutive rounds until the cursor passed it), expired (older than the topic's anytx retention keeps: never fetched, it would be pruned again)."}, []string{"topic", "result"})
	m.GASPNodes = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: Namespace, Name: "gasp_nodes_fetched_total",
		Help: "GASP nodes (transactions) fetched from a peer with /requestForeignGASPNode: missing transactions and the unproven ancestors this host did not already hold."}, []string{"peer"})
	m.GASPServed = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: Namespace, Name: "gasp_served_total",
		Help: "GASP peer routes answered, by route (sync = /requestSyncResponse, node = /requestForeignGASPNode) and result (ok, malformed, unknown-topic, replay-only, not-found, forbidden: caller not in OVERLAY_GASP_ALLOW, limited: request budget, error)."}, []string{"route", "result"})
	m.GASPSync = prometheus.NewHistogram(prometheus.HistogramOpts{Namespace: Namespace, Name: "gasp_sync_seconds",
		Help: "Time of one GASP pull of one topic from one peer, every page and replay included.", Buckets: prometheus.ExponentialBuckets(0.001, 4, 12)})
	m.GASPPeers = prometheus.NewGauge(prometheus.GaugeOpts{Namespace: Namespace, Name: "gasp_peers",
		Help: "Peers this host pulls from (OVERLAY_GASP_PEERS); 0 is no catch-up."})

	m.ReplayRounds = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: Namespace, Name: "replay_rounds_total",
		Help: "Ordered replay of one topic from one peer in a catch-up round, by peer and result: ok (the walk ended and every object it answered got a verdict), incomplete (the round's question budget ran out first, or an object got no verdict; the walk goes on next round), peer-error (the peer did not answer a question), error (the replayer failed)."}, []string{"peer", "result"})
	m.ReplayObjects = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: Namespace, Name: "replay_objects_total",
		Help: "Objects a module's replayer answered from a peer, by topic, kind (token, entry, carrier, sweep ...) and what became of each: admitted (at least one output admitted), duplicate (the topic had applied it meanwhile), refused (a verdict: SPV, the fee floor, the BEEF or the topic manager), retry (no verdict now), failed (an error that may not clear: the manager raised), waiting (not submitted: an object it needs first was not admitted), skipped (failed in five walks; no longer submitted)."}, []string{"topic", "kind", "result"})
	m.ReplayQuestions = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: Namespace, Name: "replay_questions_total",
		Help: "Lookup questions a replayer asked of a peer (POST /lookup, the application's own free classes), by peer and result: ok, refused (the peer answered an error)."}, []string{"peer", "result"})
	m.ReplayGaps = prometheus.NewGaugeVec(prometheus.GaugeOpts{Namespace: Namespace, Name: "replay_gaps",
		Help: "What the last finished replay walk of a topic from a peer found the peer holding and this host lacking that the replayer could not answer: a chain's first token whose parent no chain view gave, a token whose parent the peer did not answer, one offered and not admitted. Repaired by a later walk or the application's own fill."}, []string{"topic", "peer"})
	m.ReplayRound = prometheus.NewHistogram(prometheus.HistogramOpts{Namespace: Namespace, Name: "replay_round_seconds",
		Help: "Time of one topic's replay from one peer in a round, every question and submission included.", Buckets: prometheus.ExponentialBuckets(0.001, 4, 12)})
	m.ReplayTopics = prometheus.NewGauge(prometheus.GaugeOpts{Namespace: Namespace, Name: "replay_topics",
		Help: "Carried topics GASP never carries whose module repairs them by ordered replay; 0 with replay off (OVERLAY_REPLAY) or no peers."})
	m.CatchupRound = prometheus.NewHistogramVec(prometheus.HistogramOpts{Namespace: Namespace, Name: "catchup_round_seconds",
		Help: "Time of one catch-up round's part, by kind: gasp (every GASP pull of every topic from every peer) and replay (every replay walk). A round that was stopped, or that went on from where a reload left the one before, is not observed.", Buckets: prometheus.ExponentialBuckets(0.001, 4, 12)}, []string{"kind"})
	m.CatchupRoundRequests = prometheus.NewHistogramVec(prometheus.HistogramOpts{Namespace: Namespace, Name: "catchup_round_requests",
		Help: "Requests one catch-up round's part asked its peers, by kind (gasp: lists and nodes; replay: lookup questions). Observed with catchup_round_seconds.", Buckets: prometheus.ExponentialBuckets(1, 4, 12)}, []string{"kind"})
	m.CatchupRequests = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: Namespace, Name: "catchup_requests_total",
		Help: "Requests a catch-up round asked a peer, by peer and result: ok (the peer answered below 500 and the answer was read), failed (no answer: refused, reset, timed out, an answer that stalled or broke; or a 5xx) and set-aside (not sent, or ended while in flight: the peer was set aside for the rest of the round)."}, []string{"peer", "result"})
	m.CatchupInFlight = prometheus.NewGauge(prometheus.GaugeOpts{Namespace: Namespace, Name: "catchup_requests_in_flight",
		Help: "Catch-up requests whose answer is awaited or being read now: at most OVERLAY_GASP_ROUND_PER_PEER to one peer and OVERLAY_GASP_ROUND_BUDGET in all."})
	m.CatchupSetAside = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: Namespace, Name: "catchup_peers_set_aside_total",
		Help: "Times a peer was set aside for the rest of a catch-up round after OVERLAY_GASP_PEER_FAILURES requests to it in a row got no answer (or as many topics a 5xx, with no good answer in the round): its requests in flight are ended, its remaining topics wait for the next round, which asks it again."}, []string{"peer"})
	m.CatchupHoldState = prometheus.NewGauge(prometheus.GaugeOpts{Namespace: Namespace, Name: "catchup_hold_state",
		Help: "The catch-up hold: 0 open, 1 holding (this host's bridge shed since its last read or its engine queue is at least OVERLAY_CATCHUP_HOLD_FILL_PERCENT full: GASP and replay admissions wait so they do not compete with live ones for the topic lock), 2 open under pressure (a hold reached OVERLAY_CATCHUP_HOLD_MAX_SECONDS; open until the pressure ends). 0 when the hold is off or the bridge is unreadable."})
	m.CatchupHeld = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: Namespace, Name: "catchup_held_total",
		Help: "Catch-up admissions that waited for the hold before going to the pipeline, by kind (gasp, replay)."}, []string{"kind"})
	m.CatchupHeldSeconds = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: Namespace, Name: "catchup_held_seconds_total",
		Help: "Seconds catch-up admissions waited for the hold, by kind (gasp, replay). One admission for each topic being caught up may wait at once, so its rate can pass 1."}, []string{"kind"})
	m.CatchupHoldMaxed = prometheus.NewCounter(prometheus.CounterOpts{Namespace: Namespace, Name: "catchup_hold_maxed_total",
		Help: "Holds that reached OVERLAY_CATCHUP_HOLD_MAX_SECONDS: catch-up then ran under pressure, so it never starves. Rising means the bridge is overloaded for longer than the bound."})
	m.CatchupHoldSignalErrors = prometheus.NewCounter(prometheus.CounterOpts{Namespace: Namespace, Name: "catchup_hold_signal_errors_total",
		Help: "Reads of the bridge's /metrics (OVERLAY_GASP_SHED_URL) for the catch-up hold that failed; the hold fails open."})
	m.CatchupBridgeFill = prometheus.NewGauge(prometheus.GaugeOpts{Namespace: Namespace, Name: "catchup_bridge_queue_fill",
		Help: "The bridge's engine queue fill at the hold's last read: the larger of depth over capacity and bytes over its byte bound (0 to 1)."})

	for _, c := range []prometheus.Collector{m.Submits, m.TopicSubmits, m.Admissions, m.TopicFailures, m.Lookups, m.Verify, m.BridgeMarker,
		m.Stage, m.Admission, m.ObjectTransactions, m.ObjectInputs, m.ObjectDepth, m.Ready, m.ReconcileTip,
		m.Reconciles, m.BuildInfo, m.Duplicates,
		m.StoreInfo, m.StoreOps, m.StoreWALSyncs, m.StoreWALSync, m.StoreBlobTorn, m.RetentionRuns, m.RetentionRun, m.RetentionUnlinked,
		m.RetentionBytes, m.RetentionCandidates, m.Checkpoints, m.CheckpointPause,
		m.PruneRuns, m.PruneRun, m.PrunedOutputs, m.PrunedApplied, m.PrunedTxs, m.PrunedBlobBytes, m.PruneOldestSecond,
		m.GCRuns, m.GCRemoved, m.GCBytes,
		m.GASPSyncs, m.GASPObjects, m.GASPNodes, m.GASPServed, m.GASPSync, m.GASPPeers,
		m.ReplayRounds, m.ReplayObjects, m.ReplayQuestions, m.ReplayGaps, m.ReplayRound, m.ReplayTopics,
		m.CatchupRound, m.CatchupRoundRequests, m.CatchupRequests, m.CatchupInFlight, m.CatchupSetAside,
		m.CatchupHoldState, m.CatchupHeld, m.CatchupHeldSeconds, m.CatchupHoldMaxed, m.CatchupHoldSignalErrors, m.CatchupBridgeFill} {
		f(c)
	}
	for _, k := range CatchupKinds {
		m.CatchupHeld.WithLabelValues(k)
		m.CatchupHeldSeconds.WithLabelValues(k)
	}
	for _, route := range GASPRoutes {
		for _, r := range GASPServedResults {
			m.GASPServed.WithLabelValues(route, r)
		}
	}
	for _, op := range storeOps {
		m.StoreOps.WithLabelValues(op)
	}
	for _, r := range []string{"ok", "error"} {
		m.RetentionRuns.WithLabelValues(r)
		m.Checkpoints.WithLabelValues(r)
		m.PruneRuns.WithLabelValues(r)
		for _, mode := range []string{"dry-run", "delete"} {
			m.GCRuns.WithLabelValues(mode, r)
		}
	}
	for _, reason := range []string{"empty", "zeros", "short", "unparseable"} {
		for _, result := range []string{"repaired", "skipped"} {
			m.StoreBlobTorn.WithLabelValues(reason, result)
		}
	}
	for _, c := range GCClasses {
		m.GCRemoved.WithLabelValues(c)
		m.GCBytes.WithLabelValues(c)
	}
	// Process CPU and memory, and the Go runtime's own CPU classes.
	f(collectors.NewProcessCollector(collectors.ProcessCollectorOpts{Namespace: Namespace}))
	f(newRuntimeCollector())

	for _, r := range submitResults {
		m.Submits.WithLabelValues(r)
	}
	for _, r := range BridgeMarkerResults {
		m.BridgeMarker.WithLabelValues(r)
	}
	for _, r := range []string{ResultOK, ResultMalformed, ResultError} {
		m.Lookups.WithLabelValues(r)
	}
	for _, r := range []string{"ok", "unknown", "error"} {
		m.Reconciles.WithLabelValues(r)
	}
	for _, r := range []string{"ok", "refused", "error"} {
		m.Verify.WithLabelValues(r, "")
	}
	m.Reloads = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: Namespace, Name: "reloads_total",
		Help: "Reloads of the topic settings (SIGHUP, POST /admin/reload), by result: ok (the next host serves), unchanged (nothing to apply), rolled_back (the next host did not build; the previous settings serve again), error (the settings did not load, or nothing could be built)."}, []string{"result"})
	m.ReloadHeld = prometheus.NewGauge(prometheus.GaugeOpts{Namespace: Namespace, Name: "reload_held_seconds",
		Help: "How long the last reload that changed the topics held admissions: the old host stopping and the next one building and restoring."})
	reg.MustRegister(m.Reloads, m.ReloadHeld)
	m.Panics = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: Namespace, Name: "panics_total",
		Help: "Panics the host recovered instead of ending the process, by module (host: the host's own code) and where: build, restore, change, background, manager, precheck, lookup, notify, replay for a module; http, probe, reconcile, retention, prune, gasp, replay, shed_watch, catchup_hold for the host. Each is logged with its stack. Any rise is a bug to fix."}, []string{"module", "where"})
	m.ModuleFailed = prometheus.NewGaugeVec(prometheus.GaugeOpts{Namespace: Namespace, Name: "module_failed",
		Help: "1 for a mounted module whose background work (its terms route, its retention tick) ended in a panic and no longer runs; its topic managers and lookup services still serve, and so does every other module. 0 again once the module is built again (a restart, or a reload that rebuilds it)."}, []string{"module"})
	m.SubmitLimited = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: Namespace, Name: "submit_limited_total",
		Help: "POST /submit requests answered 429 by the per-client budget, by the budget that refused: requests (OVERLAY_SUBMIT_PER_SEC), bytes (OVERLAY_SUBMIT_BYTES_PER_SEC). Not counted in overlay_go_submits_total."}, []string{"budget"})
	reg.MustRegister(m.Panics, m.ModuleFailed, m.SubmitLimited)
	for _, w := range PanicHostWheres {
		m.Panics.WithLabelValues("host", w)
	}
	for _, b := range SubmitBudgets {
		m.SubmitLimited.WithLabelValues(b)
	}
	for _, r := range []string{"ok", "unchanged", "rolled_back", "error"} {
		m.Reloads.WithLabelValues(r)
	}
	m.PresetTopics(topics)
	return m
}

// ForgetTopics removes the per-topic series of topics a reload dropped, so
// /metrics stops reporting topics the host no longer carries.
func (m *Metrics) ForgetTopics(topics []string) {
	for _, t := range topics {
		m.TopicSubmits.DeleteLabelValues(t)
		m.Admissions.DeleteLabelValues(t)
		m.TopicFailures.DeleteLabelValues(t)
		m.Duplicates.DeleteLabelValues(t)
	}
}

// PresetTopics creates the per-topic series of every carried topic: at
// start, and for a topic a reload adds.
func (m *Metrics) PresetTopics(topics []string) {
	for _, t := range topics {
		m.TopicSubmits.WithLabelValues(t)
		m.Admissions.WithLabelValues(t)
		m.TopicFailures.WithLabelValues(t)
		m.Duplicates.WithLabelValues(t)
	}
}

// PresetModules creates the stage and admission series of every mounted
// module at zero (and of multi, when more than one is mounted), so a module
// that has admitted nothing yet shows zero rather than no series. The host
// calls it once the modules are mounted.
func (m *Metrics) PresetModules(modules []string) {
	labels := append([]string(nil), modules...)
	if len(modules) > 1 {
		labels = append(labels, ModuleMulti)
	}
	for _, mod := range modules {
		m.ModuleFailed.WithLabelValues(mod)
		for _, w := range PanicModuleWheres {
			m.Panics.WithLabelValues(mod, w)
		}
	}
	for _, mod := range labels {
		for s := Stage(0); s < nStages; s++ {
			m.Stage.WithLabelValues(s.String(), mod)
		}
		for _, r := range submitResults {
			m.Admission.WithLabelValues(r, mod)
		}
	}
}

// PresetGASP creates the catch-up series of every peer and every topic GASP
// carries at zero, so an alert or a rate reads them before the first event.
func (m *Metrics) PresetGASP(peers, topics []string) {
	m.GASPPeers.Set(float64(len(peers)))
	for _, p := range peers {
		m.CatchupSetAside.WithLabelValues(p)
		for _, r := range CatchupRequestResults {
			m.CatchupRequests.WithLabelValues(p, r)
		}
		m.GASPNodes.WithLabelValues(p)
		for _, r := range GASPSyncResults {
			m.GASPSyncs.WithLabelValues(p, r)
		}
	}
	for _, t := range topics {
		for _, r := range GASPObjectResults {
			m.GASPObjects.WithLabelValues(t, r)
		}
	}
}

// PresetPrune creates the anytx retention's per-topic series.
func (m *Metrics) PresetPrune(topics []string) {
	for _, t := range topics {
		m.PrunedOutputs.WithLabelValues(t)
		m.PrunedApplied.WithLabelValues(t)
		m.PruneOldestSecond.WithLabelValues(t)
	}
}

// PresetReplay creates the replay series of every peer and every topic a
// module repairs by replay.
func (m *Metrics) PresetReplay(peers, topics []string) {
	m.ReplayTopics.Set(float64(len(topics)))
	for _, p := range peers {
		for _, r := range ReplayRoundResults {
			m.ReplayRounds.WithLabelValues(p, r)
		}
		for _, r := range ReplayQuestionResults {
			m.ReplayQuestions.WithLabelValues(p, r)
		}
		for _, t := range topics {
			m.ReplayGaps.WithLabelValues(t, p)
		}
	}
	for _, t := range topics {
		for _, r := range ReplayObjectResults {
			m.ReplayObjects.WithLabelValues(t, "token", r)
		}
	}
}

// Stages accumulates stage durations for one submission. Code that runs
// inside the engine (topic managers, storage) finds it in the context and
// adds to it; the pipeline observes the totals once, so a stage that runs
// several times per object (a payload per admitted output) is one sample.
type Stages struct {
	mu   sync.Mutex
	d    [nStages]time.Duration
	seen [nStages]bool
}

type stagesKey struct{}

// WithStages returns a context carrying a fresh accumulator.
func WithStages(ctx context.Context) (context.Context, *Stages) {
	s := &Stages{}
	return context.WithValue(ctx, stagesKey{}, s), s
}

// StagesFrom returns the accumulator in ctx, or nil.
func StagesFrom(ctx context.Context) *Stages {
	s, _ := ctx.Value(stagesKey{}).(*Stages)
	return s
}

// Add adds d to stage. A nil receiver does nothing, so callers need not check.
func (s *Stages) Add(stage Stage, d time.Duration) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.d[stage] += d
	s.seen[stage] = true
	s.mu.Unlock()
}

// Get returns a stage's total and whether it ran.
func (s *Stages) Get(stage Stage) (time.Duration, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.d[stage], s.seen[stage]
}

// ObserveStages records every stage that ran, under the submission's module.
func (m *Metrics) ObserveStages(s *Stages, module string) {
	for st := Stage(0); st < nStages; st++ {
		if d, ok := s.Get(st); ok {
			m.Stage.WithLabelValues(st.String(), module).Observe(d.Seconds())
		}
	}
}

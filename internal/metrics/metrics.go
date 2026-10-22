// Package metrics is the host's Prometheus registry: the admission stage
// histogram (R1), the per-object work histograms (R2), CPU attribution (R3)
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
	StageAdmit                // topic managers' IdentifyAdmissibleOutputs, all topics
	StagePayload              // payload publication, outside the commit transaction
	StageCommit               // the overlay-admission-v1 commit transaction
	nStages
)

var stageNames = [nStages]string{"parse", "merkle", "scripts", "fee", "admit", "payload", "commit"}

func (s Stage) String() string { return stageNames[s] }

// Submit results, the label values of overlay_go_submits_total.
const (
	ResultOK          = "ok"          // the engine answered a STEAK
	ResultMalformed   = "malformed"   // bad header, body or BEEF: the client's fault
	ResultRefused     = "refused"     // SPV or the fee floor refused the object
	ResultUnavailable = "unavailable" // SPV could not reach a verdict (tracker, not yet, deadline)
	ResultPending     = "pending"     // the commit's outcome is unknown; a retry reconciles it
	ResultError       = "error"       // the engine or storage failed
)

var submitResults = []string{ResultOK, ResultMalformed, ResultRefused, ResultUnavailable, ResultPending, ResultError}

// Seconds from 25 us to 10 s: the SPV target is under 1 ms, and a commit on a
// loaded disk can take seconds.
var stageBuckets = []float64{0.000025, 0.00005, 0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

// Metrics holds every family. Create it with New.
type Metrics struct {
	Reg *prometheus.Registry

	Submits       *prometheus.CounterVec
	TopicSubmits  *prometheus.CounterVec
	Admissions    *prometheus.CounterVec
	TopicFailures *prometheus.CounterVec
	Lookups       *prometheus.CounterVec
	Verify        *prometheus.CounterVec

	Stage     *prometheus.HistogramVec
	Admission *prometheus.HistogramVec

	ObjectTransactions prometheus.Histogram
	ObjectInputs       prometheus.Histogram
	ObjectDepth        prometheus.Histogram

	Ready        prometheus.Gauge
	ReconcileTip prometheus.Gauge
	Reconciles   *prometheus.CounterVec
	BuildInfo    *prometheus.GaugeVec
	Conflicts    prometheus.Counter
	Recoveries   *prometheus.CounterVec
	Duplicates   *prometheus.CounterVec
}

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
	m.Stage = prometheus.NewHistogramVec(prometheus.HistogramOpts{Namespace: Namespace, Name: "admission_stage_seconds",
		Help: "R1: time per admission stage, per object (parse, merkle, scripts, fee, admit, payload, commit).", Buckets: stageBuckets}, []string{"stage"})
	m.Admission = prometheus.NewHistogramVec(prometheus.HistogramOpts{Namespace: Namespace, Name: "admission_seconds",
		Help: "One submission end to end inside the host, by result.", Buckets: stageBuckets}, []string{"result"})
	m.ObjectTransactions = prometheus.NewHistogram(prometheus.HistogramOpts{Namespace: Namespace, Name: "object_transactions",
		Help: "R2: transactions per verified object.", Buckets: prometheus.ExponentialBuckets(1, 2, 12)})
	m.ObjectInputs = prometheus.NewHistogram(prometheus.HistogramOpts{Namespace: Namespace, Name: "object_script_inputs",
		Help: "R2: input scripts executed per verified object (inputs of its unproven transactions).", Buckets: prometheus.ExponentialBuckets(1, 2, 14)})
	m.ObjectDepth = prometheus.NewHistogram(prometheus.HistogramOpts{Namespace: Namespace, Name: "object_ancestor_depth",
		Help: "R2: longest chain of unproven ancestors below the subject (0 = no unproven ancestor).", Buckets: []float64{0, 1, 2, 3, 4, 6, 8, 12, 16, 24, 32, 64, 128}})
	m.Ready = prometheus.NewGauge(prometheus.GaugeOpts{Namespace: Namespace, Name: "ready",
		Help: "1 while storage and the chain tracker both answer."})
	m.ReconcileTip = prometheus.NewGauge(prometheus.GaugeOpts{Namespace: Namespace, Name: "reconcile_tip_height",
		Help: "Highest header height whose root was reconciled into storage."})
	m.Reconciles = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: Namespace, Name: "reconcile_heights_total",
		Help: "ReconcileMerkleRoot calls per height and topic, by result (ok, unknown, error)."}, []string{"result"})
	m.Conflicts = prometheus.NewCounter(prometheus.CounterOpts{Namespace: Namespace, Name: "commit_conflicts_total",
		Help: "Admission commits that met a stale topic history fence and were submitted afresh."})
	m.Recoveries = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: Namespace, Name: "admission_recoveries_total",
		Help: "Pending admissions reconciled by the host, by the state reconciliation answered (committed, aborted, pending)."}, []string{"state"})
	m.Duplicates = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: Namespace, Name: "duplicates_total",
		Help: "Submissions of a transaction a topic already held, per topic. Answered with the original receipt; not counted as admissions."}, []string{"topic"})
	m.BuildInfo = prometheus.NewGaugeVec(prometheus.GaugeOpts{Namespace: Namespace, Name: "build_info",
		Help: "Always 1; the labels say what this binary is and links."}, []string{"version", "engine", "engine_version", "go_sdk", "bridge_spv"})

	for _, c := range []prometheus.Collector{m.Submits, m.TopicSubmits, m.Admissions, m.TopicFailures, m.Lookups, m.Verify,
		m.Stage, m.Admission, m.ObjectTransactions, m.ObjectInputs, m.ObjectDepth, m.Ready, m.ReconcileTip,
		m.Reconciles, m.BuildInfo, m.Conflicts, m.Recoveries, m.Duplicates} {
		f(c)
	}
	// R3: process CPU and memory, and the Go runtime's own CPU classes.
	f(collectors.NewProcessCollector(collectors.ProcessCollectorOpts{Namespace: Namespace}))
	f(newRuntimeCollector())

	for _, r := range submitResults {
		m.Submits.WithLabelValues(r)
		m.Admission.WithLabelValues(r)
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
	for _, st := range []string{"committed", "aborted", "pending"} {
		m.Recoveries.WithLabelValues(st)
	}
	for s := Stage(0); s < nStages; s++ {
		m.Stage.WithLabelValues(s.String())
	}
	for _, t := range topics {
		m.TopicSubmits.WithLabelValues(t)
		m.Admissions.WithLabelValues(t)
		m.TopicFailures.WithLabelValues(t)
		m.Duplicates.WithLabelValues(t)
	}
	return m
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

// ObserveStages records every stage that ran.
func (m *Metrics) ObserveStages(s *Stages) {
	for st := Stage(0); st < nStages; st++ {
		if d, ok := s.Get(st); ok {
			m.Stage.WithLabelValues(st.String()).Observe(d.Seconds())
		}
	}
}

// Package catchup is the host's GASP catch-up (BRC-88's sync, in the shape
// the shipped engines speak: since-score lists of unspent outputs, then one
// node per transaction): it serves the two peer routes a peer pulls from
// (Server), and pulls from its configured peers what this host is missing
// (Syncer), on every carried topic but the replay-only ones (ReplayOnly).
//
// What it recovers: an object the bridge shed after delivery (its engine
// queue was full) and one lost in the store's WAL window on a power
// loss. The other hosts hold them, so a pull of each peer's outputs
// newer than the last one seen from that peer finds them, within one
// interval.
//
// What it replays: each missing output's transaction as the subject of one
// submission, with the ancestry SPV needs (the transactions this host
// already holds, the rest fetched from the peer), through the pipeline: the
// same parse, overlay-bridge pkg/spv verification, topic lock, topic
// managers, BEEF blob, index rows and lookup notifications as an object off
// the lane. Never an ancestor as a subject of its own: the plane delivered
// each object as one subject, and a manager such as anytx admits every
// output of whatever it is handed.
//
// What it cannot recover: an output the peer no longer lists, because it is
// spent there. GASP carries unspent outputs; history a module keeps of
// spent ones (an anchor's predecessor, a retained coin) comes back only with
// a later object that needs it, or by the application's own replay.
package catchup

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/bsv-blockchain/go-overlay-services/pkg/core/engine"
	"github.com/bsv-blockchain/go-overlay-services/pkg/core/gasp"
	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/overlay"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/util"
	bmodule "github.com/lightwebinc/bcommon/module"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/lightwebinc/overlay-engine/internal/metrics"
	"github.com/lightwebinc/overlay-engine/internal/pipeline"
	"github.com/lightwebinc/overlay-engine/internal/safe"
)

// Defaults of Options.
const (
	DefaultPageLimit = engine.DefaultGASPSyncLimit // outputs per list request
	DefaultMaxNodes  = 1000                        // transactions fetched for one object
	// DefaultReplayRoundQuestions bounds the questions one topic's replay
	// asks one peer in a round (OVERLAY_REPLAY_ROUND_QUESTIONS).
	DefaultReplayRoundQuestions = 1024
	// skipAfter is the attempts an object may spend before the cursor
	// passes it: a failure costs failCost, a round with no verdict one.
	// So an object that fails five rounds in a row, or gets no verdict for
	// sixty, is skipped (logged, counted skipped): one object cannot hold a
	// topic's cursor for ever.
	skipAfter = 60
	failCost  = 12
)

// Store is what the syncer reads and writes of the host's storage.
type Store interface {
	GetLastInteraction(ctx context.Context, host, topic string) (float64, error)
	UpdateLastInteraction(ctx context.Context, host, topic string, since float64) error
	FindOutputs(ctx context.Context, outpoints []*transaction.Outpoint, topic string, spent *bool, includeBEEF bool) ([]*engine.Output, error)
	DoesAppliedTransactionExist(ctx context.Context, tx *overlay.AppliedTransaction) (bool, error)
}

// Submitter is the pipeline: the admission path every object takes.
type Submitter interface {
	Submit(ctx context.Context, raw []byte, topics []string) (overlay.Steak, error)
}

// Options configure a Syncer.
type Options struct {
	Peers       []string // origins (config.GASPPeers)
	Topics      []string // the topics GASP carries (Topics)
	Interval    time.Duration
	Concurrency int // objects fetched and replayed at once per pull
	// The round's budget (round.go): RoundPerPeer pulls or walks of one peer
	// at once and as many requests to it in flight, RoundBudget in all, and a
	// peer set aside for the rest of a round after PeerFailures requests to
	// it in a row got no answer. The defaults when zero.
	RoundPerPeer int
	RoundBudget  int
	PeerFailures int
	Store        Store
	// Held returns a transaction this host already holds, with its ancestry
	// (pkg/store Store.Transaction), or nil.
	Held    func(ctx context.Context, txid chainhash.Hash) (*transaction.Transaction, error)
	Submit  Submitter
	Client  util.HTTPClient
	Ready   func() bool // the first round waits for it, one interval at most
	Metrics *metrics.Metrics
	Log     *slog.Logger
	// PageLimit and MaxNodes default to DefaultPageLimit and DefaultMaxNodes.
	PageLimit uint32
	MaxNodes  int
	// Replay are the replay-only topics a module repairs by ordered replay
	// (replay.go), each with the module's replayer; ReplayQuestions and
	// ReplayObjects bound one call (the bcommon defaults when zero), and
	// ReplayRoundQuestions one topic from one peer in a round
	// (DefaultReplayRoundQuestions when zero).
	Replay               map[string]bmodule.Replayer
	ReplayQuestions      int
	ReplayObjects        int
	ReplayRoundQuestions int
	// Horizon, when set, is the oldest score worth pulling on a topic
	// (microseconds; 0 for no bound): a listed output older than it would
	// be removed again by the topic's retention (the anytx retention), so
	// it is passed as expired, never fetched. A score below 1e14 (a
	// TypeScript peer's milliseconds) is never bounded.
	Horizon func(topic string) float64
	// Gate, when set, holds each admission while this host's bridge is
	// under pressure (gate.go); nil never holds.
	Gate *Gate
	// Guard recovers a panic in a pull, a fetch or a replay walk
	// (internal/safe): that one counts an error, and the round goes on with
	// the next topic. Nil recovers and logs without counting.
	Guard *safe.Guard
}

// microsFloor is the smallest score read as microseconds since the epoch
// (1e14 us is 1973; 1e14 ms is in the year 5138).
const microsFloor = 1e14

type pair struct{ topic, peer string }

type attemptKey struct {
	peer, topic string
	txid        chainhash.Hash
}

// Syncer pulls from every peer, for every topic GASP carries, what this
// host is missing. Build it with NewSyncer; it is a prometheus.Collector of
// overlay_go_gasp_sync_lag_seconds.
type Syncer struct {
	o       Options
	lagDesc *prometheus.Desc
	wake    chan struct{}

	mu       sync.Mutex
	started  time.Time
	lastOK   map[pair]time.Time
	attempts map[attemptKey]int
	// settled are outputs a pull decided and this host does not hold
	// (refused, skipped, a duplicate whose outputs the module did not
	// admit), at or past the pair's cursor. A peer lists from the cursor
	// inclusive (score >= since, the TypeScript comparison), so the output
	// the cursor sits on is listed again by every pull; remembering it
	// spares replaying it each time. Lost on a restart: one replay then.
	settled map[pair]map[transaction.Outpoint]float64
	// walks are the replay walks, per topic and peer; skipUntil the
	// replayed objects not submitted again until then.
	walks      map[pair]*walkState
	skipUntil  map[attemptKey]time.Time
	replayDesc *prometheus.Desc
	// The round's place (round.go): done are the topics and peers done in
	// the round running (inRound), rounds the rounds finished, and resume
	// what a reload handed over as done already (Inherit).
	done    map[doneKey]bool
	resume  map[doneKey]bool
	inRound bool
	rounds  int
	// inHand are the pulls and walks running now; idle is closed when the
	// round running ends (nil between rounds).
	inHand map[pair]bool
	idle   chan struct{}
}

// NewSyncer builds a syncer.
func NewSyncer(o Options) *Syncer {
	if o.PageLimit == 0 {
		o.PageLimit = DefaultPageLimit
	}
	if o.MaxNodes <= 0 {
		o.MaxNodes = DefaultMaxNodes
	}
	if o.Concurrency <= 0 {
		o.Concurrency = 1
	}
	if o.RoundPerPeer <= 0 {
		o.RoundPerPeer = DefaultRoundPerPeer
	}
	if o.RoundBudget <= 0 {
		o.RoundBudget = DefaultRoundBudget
	}
	if o.PeerFailures <= 0 {
		o.PeerFailures = DefaultPeerFailures
	}
	if o.Log == nil {
		o.Log = slog.Default()
	}
	if o.ReplayQuestions <= 0 {
		o.ReplayQuestions = bmodule.DefaultReplayQuestions
	}
	if o.ReplayObjects <= 0 {
		o.ReplayObjects = bmodule.DefaultReplayObjects
	}
	if o.ReplayRoundQuestions <= 0 {
		o.ReplayRoundQuestions = DefaultReplayRoundQuestions
	}
	return &Syncer{
		o: o, wake: make(chan struct{}, 1),
		lagDesc: prometheus.NewDesc(metrics.Namespace+"_gasp_sync_lag_seconds",
			"Seconds since the last GASP pull of the topic from the peer that ended ok (since the syncer started, before the first): the bound on how long an object this host is missing stays missing.",
			[]string{"topic", "peer"}, nil),
		replayDesc: prometheus.NewDesc(metrics.Namespace+"_replay_lag_seconds",
			"Seconds since the last ordered replay of the topic from the peer that ended ok (since the syncer started, before the first): the bound on how long an object of a chain application this host is missing stays missing.",
			[]string{"topic", "peer"}, nil),
		started: time.Now(), lastOK: map[pair]time.Time{}, attempts: map[attemptKey]int{},
		settled: map[pair]map[transaction.Outpoint]float64{},
		walks:   map[pair]*walkState{}, skipUntil: map[attemptKey]time.Time{},
		inHand: map[pair]bool{},
	}
}

func (s *Syncer) isSettled(p pair, op transaction.Outpoint) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.settled[p][op]
	return ok
}

// settle remembers decided outputs this host does not hold, and forgets
// those below the cursor: no pull lists them again.
func (s *Syncer) settle(p pair, add map[transaction.Outpoint]float64, cursor float64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	m := s.settled[p]
	if m == nil {
		m = map[transaction.Outpoint]float64{}
		s.settled[p] = m
	}
	for op, score := range add {
		m[op] = score
	}
	for op, score := range m {
		if score < cursor {
			delete(m, op)
		}
	}
}

// Describe implements prometheus.Collector.
func (s *Syncer) Describe(ch chan<- *prometheus.Desc) {
	ch <- s.lagDesc
	ch <- s.replayDesc
}

// Collect implements prometheus.Collector: one lag per topic and peer, of
// the GASP pulls and of the replay walks.
func (s *Syncer) Collect(ch chan<- prometheus.Metric) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	for _, t := range s.o.Topics {
		for _, p := range s.o.Peers {
			since := s.started
			if ok, seen := s.lastOK[pair{t, p}]; seen {
				since = ok
			}
			ch <- prometheus.MustNewConstMetric(s.lagDesc, prometheus.GaugeValue, now.Sub(since).Seconds(), t, p)
		}
	}
	for t := range s.o.Replay {
		for _, p := range s.o.Peers {
			since := s.started
			if w := s.walks[pair{t, p}]; w != nil && !w.lastOK.IsZero() {
				since = w.lastOK
			}
			ch <- prometheus.MustNewConstMetric(s.replayDesc, prometheus.GaugeValue, now.Sub(since).Seconds(), t, p)
		}
	}
}

// Trigger asks for a round now, after the one running if any. Asked twice
// before it starts, it runs once.
func (s *Syncer) Trigger() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// Run pulls once the host is ready (after one interval at the latest), then
// every interval and after each Trigger, until ctx ends. With no peer or no
// topic it returns at once.
func (s *Syncer) Run(ctx context.Context) {
	if len(s.o.Peers) == 0 || (len(s.o.Topics) == 0 && len(s.o.Replay) == 0) {
		return
	}
	s.mu.Lock()
	s.started = time.Now()
	s.mu.Unlock()
	s.waitReady(ctx)
	t := time.NewTicker(s.o.Interval)
	defer t.Stop()
	for {
		s.Round(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		case <-s.wake:
			t.Reset(s.o.Interval)
		}
	}
}

func (s *Syncer) waitReady(ctx context.Context) {
	if s.o.Ready == nil {
		return
	}
	deadline := time.Now().Add(s.o.Interval)
	for !s.o.Ready() && time.Now().Before(deadline) {
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
}

// Tally is what one pull, or one round, did.
type Tally struct {
	Pulls, Missing int
	Results        map[string]int // per pull result
	Objects        map[string]int // per object result
	Nodes          int
}

func (t *Tally) add(o Tally) {
	t.Pulls += o.Pulls
	t.Missing += o.Missing
	t.Nodes += o.Nodes
	for k, v := range o.Results {
		t.Results[k] += v
	}
	for k, v := range o.Objects {
		t.Objects[k] += v
	}
}

func newTally() Tally { return Tally{Results: map[string]int{}, Objects: map[string]int{}} }

// Round pulls every topic GASP carries from every peer, then replays every
// topic a module repairs by replay from every peer (replay.go), each part
// on the round's schedule (round.go). It answers the GASP pulls' tally.
func (s *Syncer) Round(ctx context.Context) Tally {
	if ctx.Err() != nil {
		return newTally() // stopped before it began: the round's place stays
	}
	r := s.newRound(ctx)
	defer r.end()
	start := time.Now()
	total := r.run("gasp", s.o.Topics, func(topic string, p *peerRound) Tally { return s.pull(ctx, topic, p.peer, topicClient{p, topic}) })
	if len(s.o.Topics) > 0 {
		level := slog.LevelDebug
		if total.Missing > 0 || total.Pulls != total.Results["ok"] {
			level = slog.LevelInfo
		}
		s.o.Log.Log(ctx, level, "GASP round", "pulls", total.Pulls, "results", total.Results, "missing", total.Missing,
			"objects", total.Objects, "nodes", total.Nodes, "took", time.Since(start).Round(time.Millisecond))
	}
	s.replayRound(ctx, r)
	return total
}

// ReplayRound replays every topic a module repairs by replay from every
// peer, and answers the tally.
func (s *Syncer) ReplayRound(ctx context.Context) Tally {
	if ctx.Err() != nil {
		return newTally()
	}
	r := s.newRound(ctx)
	defer r.end()
	return s.replayRound(ctx, r)
}

func (s *Syncer) replayRound(ctx context.Context, r *round) Tally {
	start := time.Now()
	total := r.run("replay", s.replayTopics(), func(topic string, p *peerRound) Tally { return s.replay(ctx, topic, p.peer, topicClient{p, topic}) })
	if total.Pulls > 0 {
		level := slog.LevelDebug
		if total.Missing > 0 || total.Pulls != total.Results["ok"] {
			level = slog.LevelInfo
		}
		s.o.Log.Log(ctx, level, "replay round", "walks", total.Pulls, "results", total.Results, "objects", total.Objects,
			"took", time.Since(start).Round(time.Millisecond))
	}
	return total
}

// Pull is one GASP pull of topic from peer: every output the peer lists
// with a score at or past this host's cursor for the pair, page by page;
// each one this host lacks is replayed; the cursor moves to the last output
// before the first object that got no verdict.
func (s *Syncer) Pull(ctx context.Context, topic, peer string) Tally {
	return s.pull(ctx, topic, peer, s.o.Client)
}

// pull is Pull asking the peer through client (a round's, which keeps its
// budget).
func (s *Syncer) pull(ctx context.Context, topic, peer string, client util.HTTPClient) (tally Tally) {
	tally = newTally()
	tally.Pulls = 1
	start := time.Now()
	result := "ok"
	defer func() {
		if v := recover(); v != nil {
			// Outside an object's admission (those are recovered in admit
			// and counted as attempts). The cursor did not move: the next
			// round pulls this again.
			_ = s.o.Guard.Report(safe.Host, "gasp", v, "topic", topic, "peer", peer)
			result = "error"
		}
		tally.Results[result]++
		s.o.Metrics.GASPSyncs.WithLabelValues(peer, result).Inc()
		s.o.Metrics.GASPSync.Observe(time.Since(start).Seconds())
		if result == "ok" {
			s.mu.Lock()
			s.lastOK[pair{topic, peer}] = time.Now()
			s.mu.Unlock()
		}
	}()
	cursor, err := s.o.Store.GetLastInteraction(ctx, peer, topic)
	if err != nil {
		result = "error"
		s.o.Log.Warn("GASP: cursor unreadable", "topic", topic, "peer", peer, "err", err)
		return tally
	}
	remote := engine.NewOverlayGASPRemote(peer, topic, client, s.o.Concurrency)
	proven := newProvenCache()
	for {
		resp, err := remote.GetInitialResponse(ctx, &gasp.InitialRequest{Version: 1, Since: cursor, Limit: s.o.PageLimit})
		if err != nil {
			result = "peer-error"
			s.o.Log.Warn("GASP: peer list failed", "topic", topic, "peer", peer, "err", err)
			return tally
		}
		list := listed(resp)
		if len(list) == 0 {
			return tally
		}
		next, complete, err := s.page(ctx, remote, proven, topic, peer, cursor, list, &tally)
		if err != nil {
			result = "error"
			s.o.Log.Warn("GASP: page failed", "topic", topic, "peer", peer, "err", err)
			return tally
		}
		advanced := next > cursor
		if advanced {
			if err := s.o.Store.UpdateLastInteraction(ctx, peer, topic, next); err != nil {
				result = "error"
				s.o.Log.Warn("GASP: cursor unwritable", "topic", topic, "peer", peer, "err", err)
				return tally
			}
			cursor = next
		}
		if !complete {
			result = "incomplete"
			return tally
		}
		if len(resp.UTXOList) < int(s.o.PageLimit) || !advanced {
			return tally
		}
	}
}

// listed is a page's well-formed entries in score order.
func listed(resp *gasp.InitialResponse) []*gasp.Output {
	if resp == nil {
		return nil
	}
	out := make([]*gasp.Output, 0, len(resp.UTXOList))
	for _, o := range resp.UTXOList {
		if o != nil && o.Score >= 0 && !math.IsNaN(o.Score) && !math.IsInf(o.Score, 0) {
			out = append(out, o)
		}
	}
	slices.SortStableFunc(out, func(a, b *gasp.Output) int {
		switch {
		case a.Score < b.Score:
			return -1
		case a.Score > b.Score:
			return 1
		}
		return 0
	})
	return out
}

// outcome is what became of one missing transaction.
type outcome string

const (
	admitted  outcome = "admitted"
	duplicate outcome = "duplicate"
	refused   outcome = "refused"
	retry     outcome = "retry"
	failed    outcome = "failed"
	skipped   outcome = "skipped"
	// waiting: a replayed object not submitted, because one it needs first
	// (its After) was not admitted in the same answer.
	waiting outcome = "waiting"
)

// decided is an outcome the cursor may pass. An object a cancelled round
// never reached has none, and holds the cursor like a retry.
func (o outcome) decided() bool {
	switch o {
	case admitted, duplicate, refused, skipped:
		return true
	}
	return false
}

type missingTx struct {
	txid chainhash.Hash
	outs []transaction.Outpoint // the missing outputs, the first is the graph's root

	// Set by the fetch phase.
	raw     []byte // the assembled Atomic BEEF, when the fetch succeeded
	tx      *transaction.Transaction
	early   outcome // an outcome decided before admission (duplicate, or a fetch that failed)
	err     error
	nodes   int
	outcome outcome
}

// page replays what the page lists and this host lacks, and returns where
// the cursor may move and whether every listed output is held or decided.
//
// Two phases. The graphs are fetched concurrently (Concurrency at once);
// then the transactions are admitted one at a time in the peer's score
// order, its own admission order, so a transaction is never admitted before
// one it spends that the same page brings: admitted after its spender, the
// spent output would stay unspent here. A transaction that spends an
// output of one that got no verdict waits for the next round.
func (s *Syncer) page(ctx context.Context, remote *engine.OverlayGASPRemote, proven *provenCache, topic, peer string, cursor float64, list []*gasp.Output, tally *Tally) (float64, bool, error) {
	outpoints := make([]*transaction.Outpoint, len(list))
	for i, o := range list {
		outpoints[i] = o.Outpoint()
	}
	held, err := s.o.Store.FindOutputs(ctx, outpoints, topic, nil, false)
	if err != nil {
		return cursor, false, fmt.Errorf("find listed outputs: %w", err)
	}
	p := pair{topic, peer}
	var missing []*missingTx // in score order of their first listed output
	byTxid := map[chainhash.Hash]*missingTx{}
	settledBefore := make([]bool, len(list))
	var horizon float64
	if s.o.Horizon != nil {
		horizon = s.o.Horizon(topic)
	}
	expired := map[chainhash.Hash]bool{}
	exp := make([]bool, len(list))
	for i, o := range list {
		if held[i] != nil {
			continue
		}
		if s.isSettled(p, *o.Outpoint()) {
			settledBefore[i] = true
			continue
		}
		if horizon > 0 && o.Score >= microsFloor && o.Score < horizon {
			// Older than the topic keeps: pulled, it would be pruned again.
			exp[i] = true
			if !expired[o.Txid] {
				expired[o.Txid] = true
				s.o.Metrics.GASPObjects.WithLabelValues(topic, "expired").Inc()
				tally.Objects["expired"]++
			}
			continue
		}
		tally.Missing++
		m, ok := byTxid[o.Txid]
		if !ok {
			m = &missingTx{txid: o.Txid}
			byTxid[o.Txid] = m
			missing = append(missing, m)
		}
		m.outs = append(m.outs, *o.Outpoint())
	}

	// Phase 1: fetch.
	var wg sync.WaitGroup
	sem := make(chan struct{}, s.o.Concurrency)
	for _, m := range missing {
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
		}
		if ctx.Err() != nil {
			break
		}
		wg.Add(1)
		go func(m *missingTx) {
			defer func() { <-sem; wg.Done() }()
			s.fetchRecovered(ctx, remote, proven, topic, peer, m)
		}(m)
	}
	wg.Wait()

	// Phase 2: admit, in order.
	undecided := map[chainhash.Hash]bool{}
	for _, m := range missing {
		if ctx.Err() != nil {
			break // the rest keep no outcome, so the cursor holds before them
		}
		o, err := s.admit(ctx, topic, m, undecided)
		m.outcome = s.account(topic, peer, m, o, err)
		if !m.outcome.decided() {
			undecided[m.txid] = true
		}
		s.o.Metrics.GASPObjects.WithLabelValues(topic, string(m.outcome)).Inc()
		tally.Objects[string(m.outcome)]++
		tally.Nodes += m.nodes
	}

	next, complete := cursor, true
	for i, o := range list {
		if held[i] == nil && !settledBefore[i] && !exp[i] && !byTxid[o.Txid].outcome.decided() {
			complete = false
			break
		}
		next = max(next, o.Score)
	}
	add := map[transaction.Outpoint]float64{}
	for i, o := range list {
		switch {
		case exp[i]:
			add[*o.Outpoint()] = o.Score
		case held[i] == nil && !settledBefore[i]:
			if oc := byTxid[o.Txid].outcome; oc.decided() && oc != admitted {
				add[*o.Outpoint()] = o.Score
			}
		}
	}
	s.settle(p, add, next)
	return next, complete, nil
}

// fetchRecovered is fetch with a panic in it made the object's failure
// (counted as an attempt by account, like any other).
func (s *Syncer) fetchRecovered(ctx context.Context, remote *engine.OverlayGASPRemote, proven *provenCache, topic, peer string, m *missingTx) {
	defer func() {
		if v := recover(); v != nil {
			m.early, m.err = failed, s.o.Guard.Report(safe.Host, "gasp", v, "topic", topic, "peer", peer, "txid", m.txid.String())
		}
	}()
	s.fetch(ctx, remote, proven, topic, peer, m)
}

// fetch assembles one missing transaction with the ancestry SPV needs, unless
// the topic holds it already.
func (s *Syncer) fetch(ctx context.Context, remote *engine.OverlayGASPRemote, proven *provenCache, topic, peer string, m *missingTx) {
	// The topic may hold the transaction already (the lane delivered it
	// since the page was read, or this host decided it before): nothing to
	// fetch.
	applied, err := s.o.Store.DoesAppliedTransactionExist(ctx, &overlay.AppliedTransaction{Txid: &m.txid, Topic: topic})
	if err != nil {
		m.early, m.err = retry, err
		return
	}
	if applied {
		m.early = duplicate
		return
	}
	g := &graph{s: s, remote: remote, peer: peer, root: m.outs[0], have: map[chainhash.Hash]*transaction.Transaction{}, proven: proven}
	tx, err := g.resolve(ctx, m.outs[0])
	m.nodes = g.fetched
	if err != nil {
		m.early, m.err = failed, err
		if transient(err) {
			m.early = retry
		}
		return
	}
	beef, err := transaction.NewBeefFromTransaction(tx)
	if err == nil {
		m.raw, err = beef.AtomicBytes(&m.txid)
	}
	if err != nil {
		m.early, m.err = failed, fmt.Errorf("assemble BEEF: %w", err)
		return
	}
	m.tx = tx
}

// admit submits one fetched transaction through the pipeline, the admission
// path every object off the lane takes.
//
// A panic on the way (the pipeline's, the engine's) is this object's
// failure, recovered here so that account counts the attempt: an object
// that panics every round is skipped like any other that keeps failing,
// instead of holding the topic's cursor for ever.
func (s *Syncer) admit(ctx context.Context, topic string, m *missingTx, undecided map[chainhash.Hash]bool) (o outcome, err error) {
	defer func() {
		if v := recover(); v != nil {
			o, err = failed, s.o.Guard.Report(safe.Host, "gasp", v, "topic", topic, "txid", m.txid.String())
		}
	}()
	if m.early != "" {
		return m.early, m.err
	}
	for _, in := range m.tx.Inputs {
		if in.SourceTXID != nil && undecided[*in.SourceTXID] {
			return retry, fmt.Errorf("spends %s, which got no verdict this round", in.SourceTXID.String())
		}
	}
	if err := s.o.Gate.Wait(ctx, "gasp"); err != nil {
		return retry, err
	}
	steak, err := s.o.Submit.Submit(ctx, m.raw, []string{topic})
	if err != nil {
		switch pipeline.KindOf(err) {
		case pipeline.KindRefused, pipeline.KindMalformed:
			return refused, err
		case pipeline.KindUnavailable, pipeline.KindPending:
			return retry, err
		}
		return failed, err
	}
	if ai := steak[topic]; ai != nil && len(ai.OutputsToAdmit) > 0 {
		return admitted, nil
	}
	// Empty instructions: the topic manager admitted nothing (a recorded
	// refusal), or the lane delivered the object meanwhile.
	ops := make([]*transaction.Outpoint, len(m.outs))
	for i := range m.outs {
		ops[i] = &m.outs[i]
	}
	if held, err := s.o.Store.FindOutputs(ctx, ops, topic, nil, false); err == nil && slices.ContainsFunc(held, func(o *engine.Output) bool { return o != nil }) {
		return duplicate, nil
	}
	return refused, errors.New("the topic manager admitted none of its outputs")
}

// account keeps an object's attempts: a decided one is forgotten; one that
// failed or got no verdict too often is skipped, so the cursor passes it.
func (s *Syncer) account(topic, peer string, m *missingTx, o outcome, err error) outcome {
	key := attemptKey{peer: peer, topic: topic, txid: m.txid}
	s.mu.Lock()
	if o.decided() {
		delete(s.attempts, key)
		s.mu.Unlock()
		return o
	}
	cost := 1
	if o == failed {
		cost = failCost
	}
	s.attempts[key] += cost
	skip := s.attempts[key] >= skipAfter
	if skip {
		delete(s.attempts, key)
	}
	if len(s.attempts) > 100_000 { // a peer listing endless failures cannot grow this without bound
		clear(s.attempts)
	}
	s.mu.Unlock()
	if skip {
		s.o.Log.Warn("GASP: object skipped after repeated attempts; the cursor passes it", "topic", topic, "peer", peer, "txid", m.txid.String(), "err", err)
		return skipped
	}
	s.o.Log.Info("GASP: object not caught up this round", "topic", topic, "peer", peer, "txid", m.txid.String(), "result", string(o), "err", err)
	return o
}

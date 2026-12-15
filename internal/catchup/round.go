package catchup

import (
	"context"
	"errors"
	"io"
	"maps"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lightwebinc/overlay-engine/internal/safe"
)

// A round's schedule. A round is every topic from every peer: GASP pulls,
// then replay walks. Each waits for its peer's answers, so a round run one
// at a time costs the sum of every request's round trip, and one peer that
// does not answer costs its deadline for every topic. So a round runs its
// pulls and walks concurrently, within a budget:
//
//   - each peer on its own: RoundPerPeer pulls or walks of one peer at once,
//     and no more than RoundPerPeer requests to it in flight, whatever asks
//     them (a list, a node fetched for a page, a replay question);
//   - RoundBudget requests in flight to all peers together, and as many
//     pulls or walks running;
//   - one pull or walk of a topic at a time, whatever the peer: the
//     pipeline's topic lock orders admissions to a topic, but a pull reads
//     what the topic holds before it fetches, and a module's replayer walks
//     one topic's chain, so two at once on one topic would fetch and submit
//     the same objects twice;
//   - a peer that does not answer PeerFailures requests in a row (refused,
//     reset, timed out, an answer that stalls) is set aside for the rest of
//     the round: its requests in flight are ended, those waiting for a turn
//     are refused, its remaining topics are not asked, and the next round
//     asks it again. A 5xx is an answer and fails only its own pull, since
//     it may be one topic's; only when PeerFailures topics met one and the
//     peer answered nothing well in the round is the peer set aside for it.
//
// A request holds its place in the budget until its answer's body is read
// or closed, not only until the headers arrive.
//
// Within a pull nothing changes: pages in order, admissions one at a time in
// the peer's order, the cursor written as before.

// Defaults of Options.
const (
	DefaultRoundPerPeer = 8
	DefaultRoundBudget  = 32
	DefaultPeerFailures = 2
)

// errSetAside answers a request to a peer set aside for the round. It is
// transient: an object whose fetch met it is tried again next round.
var errSetAside = errors.New("catchup: the peer is set aside for the rest of this round")

// round is one round's budget and its peers.
type round struct {
	s      *Syncer
	ctx    context.Context
	global chan struct{}
	peers  []*peerRound
	// requests counts the requests sent, for the round's metrics.
	requests atomic.Int64
	// resumed: the round goes on from where a reload left the one before,
	// so it is not a whole round and its time is not observed.
	resumed bool
}

// peerRound is one peer in one round: its share of the budget and what its
// requests met. ctx ends when the round does or the peer is set aside.
type peerRound struct {
	r      *round
	peer   string
	sem    chan struct{}
	ctx    context.Context
	cancel context.CancelFunc

	mu    sync.Mutex
	fails int             // requests in a row with no answer
	ok    bool            // an answer below 500 this round
	bad   map[string]bool // topics a 5xx answered
	aside bool
}

func (s *Syncer) newRound(ctx context.Context) *round {
	r := &round{s: s, ctx: ctx, global: make(chan struct{}, s.o.RoundBudget)}
	for _, p := range s.o.Peers {
		pr := &peerRound{r: r, peer: p, sem: make(chan struct{}, s.o.RoundPerPeer), bad: map[string]bool{}}
		pr.ctx, pr.cancel = context.WithCancel(ctx)
		r.peers = append(r.peers, pr)
	}
	s.mu.Lock()
	// The pairs a reload handed over as done are done in this round; a round
	// this syncer ran and was stopped in (its context ended) starts again.
	s.done, s.resume = s.resume, nil
	r.resumed = len(s.done) > 0
	if s.done == nil {
		s.done = map[doneKey]bool{}
	}
	s.inRound = true
	s.idle = make(chan struct{})
	s.mu.Unlock()
	return r
}

// end closes the round: finished, the next starts from the first topic.
func (r *round) end() {
	for _, p := range r.peers {
		p.cancel()
	}
	s := r.s
	s.mu.Lock()
	defer s.mu.Unlock()
	if r.ctx.Err() == nil {
		s.inRound, s.done = false, nil
		s.rounds++
	}
	close(s.idle)
	s.idle = nil
}

func (p *peerRound) setAside() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.aside
}

// The outcomes of one request, for the peer's account.
const (
	answered = iota // an answer below 500, read to its end or closed
	unwell          // a 5xx
	silent          // no answer: refused, reset, timed out, a body that failed
)

// record counts one request's outcome and sets the peer aside when it is
// due.
func (p *peerRound) record(topic string, outcome int, err error) {
	m, k := p.r.s.o.Metrics, p.r.s.o.PeerFailures
	p.mu.Lock()
	switch outcome {
	case answered:
		p.fails, p.ok = 0, true
	case unwell:
		p.fails = 0
		p.bad[topic] = true
	case silent:
		p.fails++
	}
	tripped := !p.aside && (p.fails >= k || (!p.ok && len(p.bad) >= k))
	if tripped {
		p.aside = true
	}
	p.mu.Unlock()
	if outcome == answered {
		m.CatchupRequests.WithLabelValues(p.peer, "ok").Inc()
	} else {
		m.CatchupRequests.WithLabelValues(p.peer, "failed").Inc()
	}
	if tripped {
		p.cancel() // its requests in flight end now, and those waiting are refused
		m.CatchupSetAside.WithLabelValues(p.peer).Inc()
		p.r.s.o.Log.Warn("catch-up: the peer did not answer; set aside for the rest of this round, asked again in the next",
			"peer", p.peer, "failures", k, "err", err)
	}
}

// cut is the error of a request not sent, or ended, because the peer was
// set aside (counted, when count) or the round stopped.
func (p *peerRound) cut(req *http.Request, count bool) error {
	if err := req.Context().Err(); err != nil {
		return err // the round was stopped: not the peer's doing
	}
	if count {
		p.r.s.o.Metrics.CatchupRequests.WithLabelValues(p.peer, "set-aside").Inc()
	}
	return errSetAside
}

// topicClient is a peer's client for one topic's pull or walk in a round.
type topicClient struct {
	p     *peerRound
	topic string
}

// Do sends one request to the peer within the round's budget. Its place in
// the budget is held until the answer's body is read to its end or closed.
func (c topicClient) Do(req *http.Request) (*http.Response, error) {
	p := c.p
	m := p.r.s.o.Metrics
	held := 0
	sems := []chan struct{}{p.sem, p.r.global}
	release := func() {
		for _, sem := range sems[:held] {
			<-sem
		}
	}
	for _, sem := range sems {
		select {
		case sem <- struct{}{}:
			held++
		case <-p.ctx.Done(): // set aside, or the round stopped
			release()
			return nil, p.cut(req, true)
		case <-req.Context().Done():
			release()
			return nil, req.Context().Err()
		}
	}
	if p.ctx.Err() != nil {
		release()
		return nil, p.cut(req, true)
	}
	// The request ends with its own context or the peer's.
	ctx, cancel := context.WithCancel(req.Context())
	stop := context.AfterFunc(p.ctx, cancel)
	p.r.requests.Add(1)
	m.CatchupInFlight.Inc()
	var once sync.Once
	// finish gives the place back and counts the outcome, once.
	finish := func(outcome int, err error) {
		once.Do(func() {
			stop()
			cancel()
			m.CatchupInFlight.Dec()
			// The outcome is counted before the place is given back: a
			// failure that sets the peer aside must do so before a waiting
			// request can take the place and be sent.
			defer release()
			if outcome == silent && p.ctx.Err() != nil {
				_ = p.cut(req, true) // ended with the peer or the round, not its failure
				return
			}
			p.record(c.topic, outcome, err)
		})
	}
	resp, err := p.r.s.o.Client.Do(req.WithContext(ctx))
	if err != nil {
		finish(silent, err)
		if p.ctx.Err() != nil {
			return nil, p.cut(req, false)
		}
		return nil, err
	}
	outcome := answered
	if resp.StatusCode >= http.StatusInternalServerError {
		outcome = unwell
	}
	resp.Body = &heldBody{rc: resp.Body, outcome: outcome, finish: finish}
	return resp, nil
}

// heldBody is an answer's body that keeps the request's place in the budget
// until it is read to its end, fails or is closed. A read that fails (the
// peer stalled past the deadline, the connection broke) is the peer not
// answering; an answer past the size bound is not.
type heldBody struct {
	rc      io.ReadCloser
	outcome int
	finish  func(outcome int, err error)
}

func (b *heldBody) Read(p []byte) (int, error) {
	n, err := b.rc.Read(p)
	switch {
	case err == nil:
	case errors.Is(err, io.EOF), errors.Is(err, ErrAnswerTooLarge):
		b.finish(b.outcome, nil)
	default:
		b.finish(silent, err)
	}
	return n, err
}

func (b *heldBody) Close() error {
	err := b.rc.Close()
	b.finish(b.outcome, nil)
	return err
}

// queue is one peer's topics still to do in a round's part, in order.
type queue struct {
	topics  []string
	head    int
	held    []string // passed over while another peer had the topic
	running int
}

// next takes the first topic no other peer has in hand.
func (q *queue) next(busy map[string]bool) (string, bool) {
	for i, t := range q.held {
		if !busy[t] {
			q.held = append(q.held[:i], q.held[i+1:]...)
			return t, true
		}
	}
	for q.head < len(q.topics) {
		t := q.topics[q.head]
		q.head++
		if !busy[t] {
			return t, true
		}
		q.held = append(q.held, t)
	}
	return "", false
}

// run is one part of a round (kind gasp or replay): do for every topic and
// every peer, on the schedule above, and the sum of their tallies.
func (r *round) run(kind string, topics []string, do func(topic string, p *peerRound) Tally) Tally {
	s := r.s
	start, before := time.Now(), r.requests.Load()
	replay := kind == "replay"
	queues := make([]queue, len(r.peers))
	s.mu.Lock()
	for i, p := range r.peers {
		for _, t := range topics {
			if !s.done[doneKey{replay, pair{t, p.peer}}] {
				queues[i].topics = append(queues[i].topics, t)
			}
		}
	}
	s.mu.Unlock()
	type result struct {
		peer  int
		topic string
		tally Tally
	}
	total := newTally()
	busy := map[string]bool{}
	done := make(chan result)
	running := 0
	for {
		// Start what may start, a peer at a time in turn, so no peer takes
		// the whole budget.
		for started := r.ctx.Err() == nil; started; {
			started = false
			for i, p := range r.peers {
				q := &queues[i]
				if p.setAside() {
					q.topics, q.held, q.head = nil, nil, 0
					continue
				}
				if q.running >= s.o.RoundPerPeer || running >= s.o.RoundBudget {
					continue
				}
				topic, ok := q.next(busy)
				if !ok {
					continue
				}
				busy[topic] = true
				q.running++
				running++
				started = true
				s.mu.Lock()
				s.inHand[pair{topic, p.peer}] = true
				s.mu.Unlock()
				go func() {
					tally := newTally()
					defer func() {
						// A pull and a walk recover their own panics; one
						// that escapes them must not end the host from this
						// goroutine, which no loop's guard covers.
						if v := recover(); v != nil {
							_ = s.o.Guard.Report(safe.Host, kind, v, "topic", topic, "peer", p.peer)
							tally = newTally()
							tally.Pulls, tally.Results["error"] = 1, 1
						}
						done <- result{i, topic, tally}
					}()
					tally = do(topic, p)
				}()
			}
		}
		if running == 0 {
			break
		}
		x := <-done
		running--
		queues[x.peer].running--
		delete(busy, x.topic)
		total.add(x.tally)
		s.mu.Lock()
		delete(s.inHand, pair{x.topic, r.peers[x.peer].peer})
		if r.ctx.Err() == nil {
			s.done[doneKey{replay, pair{x.topic, r.peers[x.peer].peer}}] = true
		}
		s.mu.Unlock()
	}
	if r.ctx.Err() == nil && !r.resumed && total.Pulls > 0 {
		s.o.Metrics.CatchupRound.WithLabelValues(kind).Observe(time.Since(start).Seconds())
		s.o.Metrics.CatchupRoundRequests.WithLabelValues(kind).Observe(float64(r.requests.Load() - before))
	}
	return total
}

// doneKey is a topic and peer done in the round running, in its GASP part
// or its replay part.
type doneKey struct {
	replay bool
	pair
}

// closed is what Done answers between rounds.
var closed = func() chan struct{} { c := make(chan struct{}); close(c); return c }()

// Done is closed once the round running has ended, every pull and walk of
// it returned; at once when none is running. A host being replaced stops
// its syncer and waits for this before the next one takes over (Inherit).
func (s *Syncer) Done() <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.idle == nil {
		return closed
	}
	return s.idle
}

// Inherit takes over from prev, the syncer of the host a reload replaces, so
// that a change of topics does not start catch-up over. For the topics and
// peers both carry it takes:
//
//   - the round's place: if prev was in a round, this syncer's first round
//     does what that one had left; if prev was between rounds, only what prev
//     never did (the topics added);
//   - the last pull that ended ok, for the lag;
//   - for the topics kept names (those whose module was not built again):
//     the objects' attempts, the outputs decided, the objects not submitted
//     for a while and the replay walks' cursors. A module built again may
//     decide differently (a reload is how a module is fixed), and a walk's
//     cursor is the module's own, so those start afresh.
//
// The GASP cursors are in the store and need no handing over.
//
// Call it before Run, with prev stopped and its round ended (Done). A pull or
// walk prev still has in hand (Done was not waited for, or not in time) is
// handed over as nothing: it is not done, and what prev remembers of its
// topic and peer is left behind, since prev may still be changing it.
func (s *Syncer) Inherit(prev *Syncer, kept func(topic string) bool) {
	if prev == nil || prev == s {
		return
	}
	gasp := map[string]bool{}
	for _, t := range s.o.Topics {
		gasp[t] = true
	}
	peers := map[string]bool{}
	for _, p := range s.o.Peers {
		peers[p] = true
	}
	prev.mu.Lock()
	defer prev.mu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	// carried: both hosts carry the topic and peer, and prev is done with it.
	carried := func(p pair, replay bool) bool {
		if !peers[p.peer] || prev.inHand[p] {
			return false
		}
		if replay {
			return s.o.Replay[p.topic] != nil
		}
		return gasp[p.topic]
	}
	keep := func(topic string) bool { return kept == nil || kept(topic) }
	for p, at := range prev.lastOK {
		if carried(p, false) {
			s.lastOK[p] = at
		}
	}
	for k, n := range prev.attempts {
		if p := (pair{k.topic, k.peer}); keep(k.topic) && (carried(p, false) || carried(p, true)) {
			s.attempts[k] = n
		}
	}
	for k, until := range prev.skipUntil {
		if p := (pair{k.topic, k.peer}); keep(k.topic) && carried(p, true) {
			s.skipUntil[k] = until
		}
	}
	for p, m := range prev.settled {
		if keep(p.topic) && carried(p, false) {
			s.settled[p] = maps.Clone(m)
		}
	}
	for p, w := range prev.walks {
		if keep(p.topic) && carried(p, true) {
			s.walks[p] = &walkState{cursor: w.cursor, gaps: w.gaps, lastOK: w.lastOK}
		}
	}
	var did map[doneKey]bool
	switch {
	case prev.inRound:
		did = prev.done
	case prev.rounds > 0:
		// Between rounds: everything prev carried was done in its last.
		did = map[doneKey]bool{}
		for _, p := range prev.o.Peers {
			for _, t := range prev.o.Topics {
				did[doneKey{false, pair{t, p}}] = true
			}
			for t := range prev.o.Replay {
				did[doneKey{true, pair{t, p}}] = true
			}
		}
	default:
		did = prev.resume // prev took over itself and never ran
	}
	s.resume = map[doneKey]bool{}
	for k := range did {
		if carried(k.pair, k.replay) && (!k.replay || keep(k.topic)) {
			s.resume[k] = true
		}
	}
}

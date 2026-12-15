package catchup

import (
	"context"
	"errors"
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
//   - a peer whose requests fail PeerFailures times in a row is set aside
//     for the rest of the round: its requests in flight end, its remaining
//     topics are not asked, and the next round asks it again.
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

// peerRound is one peer in one round: the client its pulls and walks ask
// through, which keeps the budget and counts the failures in a row.
type peerRound struct {
	r    *round
	peer string
	sem  chan struct{}

	mu    sync.Mutex
	fails int
	aside bool
}

func (s *Syncer) newRound(ctx context.Context) *round {
	r := &round{s: s, ctx: ctx, global: make(chan struct{}, s.o.RoundBudget)}
	for _, p := range s.o.Peers {
		r.peers = append(r.peers, &peerRound{r: r, peer: p, sem: make(chan struct{}, s.o.RoundPerPeer)})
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
	s.mu.Unlock()
	return r
}

// end closes the round: finished, the next starts from the first topic.
func (r *round) end() {
	s := r.s
	s.mu.Lock()
	defer s.mu.Unlock()
	if r.ctx.Err() == nil {
		s.inRound, s.done = false, nil
		s.rounds++
	}
}

func (p *peerRound) setAside() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.aside
}

// Do sends one request to the peer within the round's budget.
func (p *peerRound) Do(req *http.Request) (*http.Response, error) {
	m := p.r.s.o.Metrics
	ctx := req.Context()
	for _, sem := range []chan struct{}{p.sem, p.r.global} {
		select {
		case sem <- struct{}{}:
			defer func() { <-sem }()
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if p.setAside() { // before it was asked, or while it waited for its turn
		m.CatchupRequests.WithLabelValues(p.peer, "set-aside").Inc()
		return nil, errSetAside
	}
	p.r.requests.Add(1)
	m.CatchupInFlight.Inc()
	resp, err := p.r.s.o.Client.Do(req)
	m.CatchupInFlight.Dec()
	if err != nil && ctx.Err() != nil {
		return resp, err // the round was stopped: not the peer's failure
	}
	failed := err != nil || resp.StatusCode >= http.StatusInternalServerError
	p.mu.Lock()
	tripped := false
	if failed {
		p.fails++
		if p.fails >= p.r.s.o.PeerFailures && !p.aside {
			p.aside, tripped = true, true
		}
	} else {
		p.fails = 0
	}
	p.mu.Unlock()
	if failed {
		m.CatchupRequests.WithLabelValues(p.peer, "failed").Inc()
	} else {
		m.CatchupRequests.WithLabelValues(p.peer, "ok").Inc()
	}
	if tripped {
		m.CatchupSetAside.WithLabelValues(p.peer).Inc()
		p.r.s.o.Log.Warn("catch-up: the peer did not answer; set aside for the rest of this round, asked again in the next",
			"peer", p.peer, "failures_in_a_row", p.r.s.o.PeerFailures, "err", err)
	}
	return resp, err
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
		if r.ctx.Err() == nil {
			s.mu.Lock()
			s.done[doneKey{replay, pair{x.topic, r.peers[x.peer].peer}}] = true
			s.mu.Unlock()
		}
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

// Inherit takes over from prev, the syncer of the host a reload replaces, so
// that a change of topics does not start catch-up over: what prev remembers
// of the topics and peers both carry (the last pull that ended ok, the
// objects' attempts, the outputs decided, the objects not submitted for a
// while), the replay walks' cursors of the topics keepWalk names (those whose
// module was not built again: a cursor is the module's own), and the round's
// place. If prev was in a round, this syncer's first round does what that one
// had left; if prev was between rounds, it does only what prev never did (the
// topics added). The GASP cursors are in the store and need no handing over.
//
// Call it before Run. prev should be stopped; a pull it still has in hand is
// not counted done, and is done again.
func (s *Syncer) Inherit(prev *Syncer, keepWalk func(topic string) bool) {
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
	walked := func(t string) bool { return s.o.Replay[t] != nil && (keepWalk == nil || keepWalk(t)) }
	carried := func(k doneKey) bool {
		if !peers[k.peer] {
			return false
		}
		if k.replay {
			return walked(k.topic)
		}
		return gasp[k.topic]
	}
	known := func(peer, topic string) bool { return peers[peer] && (gasp[topic] || s.o.Replay[topic] != nil) }

	prev.mu.Lock()
	defer prev.mu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	for p, at := range prev.lastOK {
		if peers[p.peer] && gasp[p.topic] {
			s.lastOK[p] = at
		}
	}
	for k, n := range prev.attempts {
		if known(k.peer, k.topic) {
			s.attempts[k] = n
		}
	}
	for k, until := range prev.skipUntil {
		if known(k.peer, k.topic) {
			s.skipUntil[k] = until
		}
	}
	for p, m := range prev.settled {
		if peers[p.peer] && gasp[p.topic] {
			s.settled[p] = maps.Clone(m)
		}
	}
	for p, w := range prev.walks {
		if peers[p.peer] && walked(p.topic) {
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
		if carried(k) {
			s.resume[k] = true
		}
	}
}

package catchup

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-overlay-services/pkg/core/engine"
	"github.com/bsv-blockchain/go-overlay-services/pkg/core/gasp"
	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/overlay"
	"github.com/bsv-blockchain/go-sdk/transaction"
	bmodule "github.com/lightwebinc/bcommon/module"
	promtest "github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/lightwebinc/overlay-engine/internal/metrics"
	"github.com/lightwebinc/overlay-engine/internal/pipeline"
	"github.com/lightwebinc/overlay-engine/internal/testutil"
)

// answer is how a fake peer answers one request: after wait, either nothing
// (fail), or status with the list; with stall the headers come and the body
// never does (it fails after wait); pad bytes are added to the body, which
// is then read a piece at a time with pause between.
type answer struct {
	wait   time.Duration
	fail   bool
	status int
	stall  bool
	pad    int
	pause  time.Duration
}

// fakePeers is the HTTP client of a round's tests: every peer answers a
// list request after delay with what lists names for the topic (nothing by
// default), or as how says; a peer in hung answers nothing and fails after
// hang. A request is in flight until its answer's body is read or closed,
// and what was in flight is counted.
type fakePeers struct {
	delay time.Duration
	hung  map[string]bool
	hang  time.Duration
	lists map[string][]*gasp.Output // by topic
	how   func(peer, topic string) answer
	// on, when set, is called with each request's topic before it is answered.
	on func(peer, topic string)

	mu        sync.Mutex
	now, most int            // requests in flight, and the most there were
	byPeer    map[string]int // in flight by peer
	mostPeer  int
	byTopic   map[string]int // in flight by topic
	mostTopic int
	asked     map[string]int // requests by peer
	pulled    map[string]int // requests by topic and peer
	cut       int            // requests ended by their context
}

// fakeBody is an answer's body; the request is in flight until it ends.
type fakeBody struct {
	io.Reader
	once sync.Once
	end  func()
}

func (b *fakeBody) Read(p []byte) (int, error) {
	n, err := b.Reader.Read(p)
	if err != nil {
		b.once.Do(b.end)
	}
	return n, err
}

func (b *fakeBody) Close() error { b.once.Do(b.end); return nil }

// slowReader gives r a piece at a time, pausing before each.
type slowReader struct {
	r     io.Reader
	pause time.Duration
}

func (s slowReader) Read(p []byte) (int, error) {
	time.Sleep(s.pause)
	return s.r.Read(p[:min(len(p), 64<<10)])
}

// stalled is a body that never comes: it fails after wait, or when ctx ends.
type stalled struct {
	ctx  context.Context
	wait time.Duration
}

func (s stalled) Read([]byte) (int, error) {
	select {
	case <-time.After(s.wait):
		return 0, errors.New("no body within the deadline")
	case <-s.ctx.Done():
		return 0, s.ctx.Err()
	}
}

func (f *fakePeers) Do(req *http.Request) (*http.Response, error) {
	peer, topic := "http://"+req.URL.Host, req.Header.Get("X-BSV-Topic")
	f.mu.Lock()
	if f.asked == nil {
		f.byPeer, f.byTopic, f.asked, f.pulled = map[string]int{}, map[string]int{}, map[string]int{}, map[string]int{}
	}
	f.now++
	f.byPeer[peer]++
	f.byTopic[topic]++
	f.asked[peer]++
	f.pulled[topic+" "+peer]++
	f.most, f.mostPeer, f.mostTopic = max(f.most, f.now), max(f.mostPeer, f.byPeer[peer]), max(f.mostTopic, f.byTopic[topic])
	a := answer{wait: f.delay, status: http.StatusOK}
	if f.hung[peer] {
		a = answer{wait: f.hang, fail: true}
	}
	f.mu.Unlock()
	end := func() {
		f.mu.Lock()
		f.now--
		f.byPeer[peer]--
		f.byTopic[topic]--
		f.mu.Unlock()
	}
	if f.on != nil {
		f.on(peer, topic)
	}
	if f.how != nil {
		a = f.how(peer, topic)
	}
	ctx := req.Context()
	if a.wait > 0 && !a.stall {
		select {
		case <-time.After(a.wait):
		case <-ctx.Done():
		}
	}
	if err := ctx.Err(); err != nil {
		f.mu.Lock()
		f.cut++
		f.mu.Unlock()
		end()
		return nil, err
	}
	if a.fail {
		end()
		return nil, errors.New("no answer within the deadline")
	}
	if a.stall {
		return &http.Response{StatusCode: http.StatusOK, Body: &fakeBody{Reader: stalled{ctx, a.wait}, end: end}, Header: http.Header{}}, nil
	}
	if a.status != 0 && a.status != http.StatusOK {
		return &http.Response{StatusCode: a.status, Body: &fakeBody{Reader: strings.NewReader(`{"error":"x"}`), end: end}, Header: http.Header{}}, nil
	}
	var ask gasp.InitialRequest
	body, _ := io.ReadAll(req.Body)
	_ = json.Unmarshal(body, &ask)
	resp := struct {
		gasp.InitialResponse
		Pad string `json:"pad,omitempty"`
	}{InitialResponse: gasp.InitialResponse{UTXOList: []*gasp.Output{}}, Pad: strings.Repeat("x", a.pad)}
	for _, o := range f.lists[topic] {
		if o.Score >= ask.Since {
			resp.UTXOList = append(resp.UTXOList, o)
		}
	}
	out, _ := json.Marshal(resp)
	var r io.Reader = bytes.NewReader(out)
	if a.pause > 0 {
		r = slowReader{r, a.pause}
	}
	return &http.Response{StatusCode: http.StatusOK, Body: &fakeBody{Reader: r, end: end}, Header: http.Header{}}, nil
}

func (f *fakePeers) count(peer string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.asked[peer]
}

func topicNames(prefix string, n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("%s%03d", prefix, i)
	}
	return out
}

func roundSyncer(o Options) (*Syncer, *metrics.Metrics) {
	m := metrics.New(nil)
	o.Interval, o.Metrics, o.Log = time.Minute, m, slog.New(slog.NewTextHandler(io.Discard, nil))
	if o.Store == nil {
		o.Store = fakeStore{}
	}
	return NewSyncer(o), m
}

// TestRoundConcurrency: 160 topics from a peer some milliseconds away. One
// request at a time is 160 round trips one after another; eight at a time
// keeps eight in flight; three such peers each keep their own eight, within
// the budget for all; and no topic is ever asked of two peers at once.
func TestRoundConcurrency(t *testing.T) {
	const delay = 5 * time.Millisecond
	topics := topicNames("tm_lab_", 160)
	run := func(peers []string, perPeer, budget int) (time.Duration, *fakePeers, *metrics.Metrics) {
		f := &fakePeers{delay: delay}
		s, m := roundSyncer(Options{Peers: peers, Topics: topics, Client: f, RoundPerPeer: perPeer, RoundBudget: budget})
		start := time.Now()
		tally := s.Round(t.Context())
		took := time.Since(start)
		if want := len(topics) * len(peers); tally.Pulls != want || tally.Results["ok"] != want {
			t.Fatalf("%d peers at %d: tally %+v", len(peers), perPeer, tally)
		}
		for _, p := range peers {
			if f.count(p) != len(topics) {
				t.Fatalf("%d peers at %d: %d requests to %s", len(peers), perPeer, f.count(p), p)
			}
			if got := promtest.ToFloat64(m.CatchupRequests.WithLabelValues(p, "ok")); got != float64(len(topics)) {
				t.Fatalf("requests counted for %s: %v", p, got)
			}
		}
		if got := promtest.ToFloat64(m.CatchupInFlight); got != 0 {
			t.Fatalf("in flight after the round: %v", got)
		}
		if n := promtest.CollectAndCount(m.CatchupRound); n != 1 {
			t.Fatalf("round histogram series: %d", n)
		}
		return took, f, m
	}
	one := []string{"http://192.0.2.1:8280"}
	three := []string{"http://192.0.2.1:8280", "http://192.0.2.2:8280", "http://192.0.2.3:8280"}

	serial, f, _ := run(one, 1, 1)
	if f.most != 1 {
		t.Fatalf("one at a time: %d in flight", f.most)
	}
	eight, f, _ := run(one, 8, 32)
	if f.most != 8 || f.mostTopic != 1 {
		t.Fatalf("eight at a time: %d in flight, %d on one topic", f.most, f.mostTopic)
	}
	// The one bound on time: 160 requests one after another cannot take
	// less than 160 delays (0.8 s), and eight at a time take about 0.1 s.
	if eight >= 160*delay {
		t.Fatalf("eight at a time took %v, no less than one at a time can (%v)", eight, 160*delay)
	}
	all, f, _ := run(three, 8, 32)
	if f.mostPeer != 8 || f.most > 24 || f.most < 9 || f.mostTopic != 1 {
		t.Fatalf("three peers: %d in flight to one peer, %d in all, %d on one topic", f.mostPeer, f.most, f.mostTopic)
	}
	// The budget binds across peers.
	_, f, _ = run(three, 8, 10)
	if f.most > 10 || f.mostPeer > 8 {
		t.Fatalf("a budget of 10: %d in flight, %d to one peer", f.most, f.mostPeer)
	}
	t.Logf("160 topics, %v a request: one at a time %v, eight at a time %v (%.1fx), three peers at eight %v",
		delay, serial.Round(time.Millisecond), eight.Round(time.Millisecond), float64(serial)/float64(eight), all.Round(time.Millisecond))
}

// TestRoundCountsBeforeItFreesThePlace: a request that fails is counted
// before its place is free, so the failure that sets the peer aside lands
// before a request waiting for that place can be sent.
func TestRoundCountsBeforeItFreesThePlace(t *testing.T) {
	const peer = "http://192.0.2.2:8280"
	for i := range 200 {
		f := &fakePeers{hung: map[string]bool{peer: true}, hang: time.Millisecond}
		s, _ := roundSyncer(Options{Peers: []string{peer}, Topics: []string{"tm_a"}, Client: f, RoundPerPeer: 1, PeerFailures: 1})
		r := s.newRound(t.Context())
		c := topicClient{r.peers[0], "tm_a"}
		ask := func() error {
			req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, peer+"/requestSyncResponse", strings.NewReader("{}"))
			if err != nil {
				return err
			}
			resp, err := c.Do(req)
			if err == nil {
				_ = resp.Body.Close()
			}
			return err
		}
		first := make(chan error, 1)
		go func() { first <- ask() }()
		// The second asks while the first holds the one place.
		for f.count(peer) == 0 {
			time.Sleep(50 * time.Microsecond)
		}
		second := ask()
		if err := <-first; err == nil {
			t.Fatalf("run %d: the first request: %v", i, err)
		}
		if !errors.Is(second, errSetAside) || f.count(peer) != 1 {
			t.Fatalf("run %d: the waiting request: %v, %d requests sent", i, second, f.count(peer))
		}
		r.end()
	}
}

// TestRoundSetsAFailedPeerAside: a peer that takes requests and does not
// answer is asked its failures in a row, not once a topic; the healthy peer
// is pulled in full; and the next round asks the peer again.
func TestRoundSetsAFailedPeerAside(t *testing.T) {
	const hang = 100 * time.Millisecond
	good, hung := "http://192.0.2.1:8280", "http://192.0.2.2:8280"
	topics := topicNames("tm_lab_", 40)
	for _, perPeer := range []int{1, 8} {
		f := &fakePeers{hung: map[string]bool{hung: true}, hang: hang}
		s, m := roundSyncer(Options{Peers: []string{good, hung}, Topics: topics, Client: f, RoundPerPeer: perPeer, PeerFailures: 2})
		start := time.Now()
		tally := s.Round(t.Context())
		took := time.Since(start)
		if tally.Results["ok"] != len(topics) {
			t.Fatalf("at %d: the healthy peer's pulls: %+v", perPeer, tally)
		}
		// Not 40 deadlines: two in a row one at a time; eight at a time,
		// the eight in flight and the one that took the first failure's
		// place before the second was counted (PeerFailures is 2).
		if n := f.count(hung); n < 2 || n > max(2, perPeer+1) {
			t.Fatalf("at %d: %d requests to the hung peer", perPeer, n)
		}
		if got := promtest.ToFloat64(m.CatchupSetAside.WithLabelValues(hung)); got != 1 {
			t.Fatalf("at %d: set aside %v times", perPeer, got)
		}
		// A pull that began after the first failure may be cut before its
		// request is sent, when the second failure lands first: a pull that
		// failed, and no request.
		if pe := tally.Results["peer-error"]; pe < f.count(hung) || pe > max(2, perPeer+1) || tally.Pulls != len(topics)+pe {
			t.Fatalf("at %d: tally %+v, %d requests to the hung peer", perPeer, tally, f.count(hung))
		}
		t.Logf("at %d a peer: 40 topics, one peer hung for %v a request: round %v, %d requests to it (%v one a topic)",
			perPeer, hang, took.Round(time.Millisecond), f.count(hung), 40*hang/time.Duration(perPeer))
		// The next round asks it again, and it answers now.
		before := f.count(hung)
		f.mu.Lock()
		f.hung = nil
		f.mu.Unlock()
		if tally := s.Round(t.Context()); tally.Results["ok"] != 2*len(topics) || f.count(hung)-before != len(topics) {
			t.Fatalf("at %d: the round after: %+v", perPeer, tally)
		}
	}
}

// TestRoundSetAsideEndsWhatWaits: when a peer is set aside, its requests in
// flight are ended and those waiting for a turn are refused, at once: the
// round does not wait out their deadlines.
func TestRoundSetAsideEndsWhatWaits(t *testing.T) {
	good, hung := "http://192.0.2.1:8280", "http://192.0.2.2:8280"
	topics := topicNames("tm_lab_", 40)
	// The first two topics fail fast; every other request to the peer hangs
	// for a minute, far past the test.
	f := &fakePeers{}
	f.how = func(peer, topic string) answer {
		switch {
		case peer != hung:
			return answer{status: http.StatusOK}
		case topic == topics[0] || topic == topics[1]:
			return answer{wait: 20 * time.Millisecond, fail: true}
		}
		return answer{wait: time.Minute, fail: true}
	}
	s, m := roundSyncer(Options{Peers: []string{good, hung}, Topics: topics, Client: f, RoundPerPeer: 8, PeerFailures: 2})
	done := make(chan Tally, 1)
	go func() { done <- s.Round(t.Context()) }()
	select {
	case tally := <-done:
		// Eight pulls in flight, and a ninth if the first failure freed a
		// place before the second set the peer aside.
		if n := tally.Results["peer-error"]; tally.Results["ok"] != len(topics) || n < 8 || n > 9 {
			t.Fatalf("tally %+v", tally)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("the round waited for the requests of a peer set aside")
	}
	// Every request sent but the two that failed was ended, none waited out.
	if n := f.count(hung); n < 8 || n > 9 || f.cut != n-2 {
		t.Fatalf("%d requests to the peer, %d ended when it was set aside", n, f.cut)
	}
	if got := promtest.ToFloat64(m.CatchupRequests.WithLabelValues(hung, "set-aside")); got < float64(f.cut) {
		t.Fatalf("counted set-aside: %v, %d were ended", got, f.cut)
	}
	if got := promtest.ToFloat64(m.CatchupRequests.WithLabelValues(hung, "failed")); got != 2 {
		t.Fatalf("counted failed: %v", got)
	}
	if got := promtest.ToFloat64(m.CatchupInFlight); got != 0 {
		t.Fatalf("in flight after the round: %v", got)
	}
}

// TestRoundServerErrorsAreTheTopics: a 5xx fails its own pull and does not
// set the peer aside while the peer answers other topics; a peer that
// answers nothing but 5xx is set aside once as many topics met one.
func TestRoundServerErrorsAreTheTopics(t *testing.T) {
	some, every := "http://192.0.2.1:8280", "http://192.0.2.2:8280"
	topics := topicNames("tm_lab_", 40)
	f := &fakePeers{}
	f.how = func(peer, topic string) answer {
		if peer == every || topic == topics[1] || topic == topics[2] || topic == topics[3] {
			return answer{status: http.StatusInternalServerError}
		}
		return answer{status: http.StatusOK}
	}
	// One at a time, so the three broken topics come in a row, after one
	// that answers well.
	s, m := roundSyncer(Options{Peers: []string{some, every}, Topics: topics, Client: f, RoundPerPeer: 1, PeerFailures: 2})
	tally := s.Round(t.Context())
	if f.count(some) != len(topics) || tally.Results["ok"] != len(topics)-3 {
		t.Fatalf("the peer with three broken topics: %d requests, tally %+v", f.count(some), tally)
	}
	if got := promtest.ToFloat64(m.CatchupSetAside.WithLabelValues(some)); got != 0 {
		t.Fatalf("set aside for three topics' 5xx: %v", got)
	}
	if got := promtest.ToFloat64(m.CatchupSetAside.WithLabelValues(every)); got != 1 || f.count(every) != 2 {
		t.Fatalf("the peer that answers only 5xx: set aside %v times after %d requests", got, f.count(every))
	}
	if tally.Results["peer-error"] != 3+2 {
		t.Fatalf("tally %+v", tally)
	}
}

// TestRoundHoldsItsPlaceForTheBody: a request is in flight until its answer
// is read, not until its headers come. Large answers read slowly never put
// more than the bound in flight, and an answer whose body never comes is the
// peer not answering: it is set aside.
func TestRoundHoldsItsPlaceForTheBody(t *testing.T) {
	peer, stalls := "http://192.0.2.1:8280", "http://192.0.2.2:8280"
	topics := topicNames("tm_lab_", 24)
	f := &fakePeers{}
	f.how = func(p, _ string) answer {
		if p == stalls {
			return answer{stall: true, wait: 50 * time.Millisecond}
		}
		return answer{status: http.StatusOK, pad: 1 << 20, pause: time.Millisecond} // 1 MiB in 64 KiB pieces
	}
	s, m := roundSyncer(Options{Peers: []string{peer, stalls}, Topics: topics, Client: f, RoundPerPeer: 4, RoundBudget: 6, PeerFailures: 2})
	tally := s.Round(t.Context())
	if tally.Results["ok"] != len(topics) {
		t.Fatalf("tally %+v", tally)
	}
	if f.mostPeer > 4 || f.most > 6 || f.most < 4 {
		t.Fatalf("in flight while bodies were read: %d to one peer (bound 4), %d in all (bound 6)", f.mostPeer, f.most)
	}
	if got := promtest.ToFloat64(m.CatchupSetAside.WithLabelValues(stalls)); got != 1 {
		t.Fatalf("a peer whose bodies never come: set aside %v times", got)
	}
	if n := f.count(stalls); n < 2 || n > 5 { // four at a time, and the one that took the first failure's place
		t.Fatalf("%d requests to the stalling peer", n)
	}
	if got := promtest.ToFloat64(m.CatchupInFlight); got != 0 {
		t.Fatalf("in flight after the round: %v", got)
	}
}

// slowReplayer walks every topic in one call and counts the walks of one
// topic that ran at once.
type slowReplayer struct {
	mu      sync.Mutex
	running map[string]int
	most    int
}

func (r *slowReplayer) Replay(_ context.Context, q *bmodule.ReplayRequest) (*bmodule.ReplayAnswer, error) {
	r.mu.Lock()
	r.running[q.Topic]++
	r.most = max(r.most, r.running[q.Topic])
	r.mu.Unlock()
	time.Sleep(2 * time.Millisecond)
	r.mu.Lock()
	r.running[q.Topic]--
	r.mu.Unlock()
	return &bmodule.ReplayAnswer{Done: true, Questions: 1}, nil
}

// TestRoundOneTopicAtATime: with more peers than topics to spare, no topic
// is pulled or walked from two peers at once, and every topic is done from
// every peer.
func TestRoundOneTopicAtATime(t *testing.T) {
	peers := []string{"http://192.0.2.1:8280", "http://192.0.2.2:8280", "http://192.0.2.3:8280"}
	topics := topicNames("tm_lab_", 6)
	rp := &slowReplayer{running: map[string]int{}}
	replay := map[string]bmodule.Replayer{}
	for _, tp := range topicNames("tm_bstore_", 5) {
		replay[tp] = rp
	}
	f := &fakePeers{delay: 5 * time.Millisecond}
	s, _ := roundSyncer(Options{Peers: peers, Topics: topics, Client: f, Replay: replay})
	for range 3 {
		if tally := s.Round(t.Context()); tally.Pulls != 18 || tally.Results["ok"] != 18 {
			t.Fatalf("tally %+v", tally)
		}
	}
	if f.mostTopic != 1 || rp.most != 1 {
		t.Fatalf("at once on one topic: %d pulls, %d walks", f.mostTopic, rp.most)
	}
	if f.most < 2 {
		t.Fatalf("nothing ran at once: %d in flight", f.most)
	}
	for _, tp := range topics {
		for _, p := range peers {
			if n := f.pulled[tp+" "+p]; n != 3 {
				t.Fatalf("%s from %s: %d pulls in 3 rounds", tp, p, n)
			}
		}
	}
}

// ledger is the store and the pipeline of the equivalence test: it keeps the
// cursors, admits by name, and records what each topic was handed, in order.
type ledger struct {
	mu       sync.Mutex
	cursors  map[string]float64
	admitted map[string]bool     // topic and txid
	order    map[string][]string // by topic: the objects submitted
	verdict  func(topic string, raw []byte) error
	txs      map[chainhash.Hash][]byte // BEEF by txid, what the host "holds"
}

func (l *ledger) GetLastInteraction(_ context.Context, peer, topic string) (float64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.cursors[peer+" "+topic], nil
}

func (l *ledger) UpdateLastInteraction(_ context.Context, peer, topic string, since float64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.cursors[peer+" "+topic] = since
	return nil
}

func (l *ledger) FindOutputs(_ context.Context, ops []*transaction.Outpoint, topic string, _ *bool, _ bool) ([]*engine.Output, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]*engine.Output, len(ops))
	for i, op := range ops {
		if l.admitted[topic+" "+op.Txid.String()] {
			out[i] = &engine.Output{}
		}
	}
	return out, nil
}

func (l *ledger) DoesAppliedTransactionExist(_ context.Context, tx *overlay.AppliedTransaction) (bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.admitted[tx.Topic+" "+tx.Txid.String()], nil
}

func (l *ledger) held(_ context.Context, txid chainhash.Hash) (*transaction.Transaction, error) {
	return transaction.NewTransactionFromBEEF(l.txs[txid]) // its own copy, as the store parses one
}

func (l *ledger) Submit(_ context.Context, raw []byte, topics []string) (overlay.Steak, error) {
	topic := topics[0]
	name := string(raw)
	if _, tx, _, err := transaction.ParseBeef(raw); err == nil && tx != nil {
		name = tx.TxID().String()
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.order[topic] = append(l.order[topic], name)
	if err := l.verdict(topic, raw); err != nil {
		return nil, err
	}
	l.admitted[topic+" "+name] = true
	return overlay.Steak{topic: &overlay.AdmittanceInstructions{OutputsToAdmit: []uint32{0}}}, nil
}

// chainReplayer answers one topic's walk from its cursor alone, so the walk
// is the same whichever peer is asked first: two objects in order, then one
// the pipeline fails, then done.
type chainReplayer struct{}

func named(name string) chainhash.Hash { return chainhash.Hash(sha256.Sum256([]byte(name))) }

func (chainReplayer) Replay(_ context.Context, r *bmodule.ReplayRequest) (*bmodule.ReplayAnswer, error) {
	o := func(name string, after ...string) bmodule.ReplayObject {
		x := bmodule.ReplayObject{Txid: named(r.Topic + name), BEEF: []byte(r.Topic + name), Kind: "token"}
		for _, a := range after {
			x.After = append(x.After, named(r.Topic+a))
		}
		return x
	}
	switch r.Cursor {
	case nil:
		return &bmodule.ReplayAnswer{Objects: []bmodule.ReplayObject{o("/a"), o("/b", "/a")}, Cursor: 1, Questions: 1}, nil
	case 1:
		return &bmodule.ReplayAnswer{Objects: []bmodule.ReplayObject{o("/bad"), o("/late", "/bad")}, Cursor: 2, Questions: 1, Gaps: 1}, nil
	}
	return &bmodule.ReplayAnswer{Done: true, Questions: 1}, nil
}

// TestRoundEqualsSerial: seven rounds over the same peers and objects, once
// as the rounds ran before (one pull at a time, topic by topic, then the
// walks) and once on the schedule, leave the same cursors, the same attempts
// and skips, the same decided outputs, the same walks, the same tallies, and
// hand every topic the same objects in the same order.
func TestRoundEqualsSerial(t *testing.T) {
	peers := []string{"http://192.0.2.1:8280", "http://192.0.2.2:8280"}
	topics := topicNames("tm_lab_", 12)
	replayTopics := topicNames("tm_bstore_", 8)
	// Each topic lists four transactions: the first and last are admitted,
	// the second fails every time (skipped after five rounds, which lets the
	// cursor pass it), the third gets no verdict.
	lists := map[string][]*gasp.Output{}
	txs := map[chainhash.Hash][]byte{}
	fails, retries := map[string]bool{}, map[string]bool{}
	for i, tp := range topics {
		f := testutil.NewFixture(t, byte(0x60+i))
		for v := range uint32(4) {
			tx := f.Spend(t, v)
			txs[*tx.TxID()] = testutil.BEEF(t, tx)
			lists[tp] = append(lists[tp], &gasp.Output{Txid: *tx.TxID(), OutputIndex: 0, Score: float64(10 * (v + 1))})
			switch v {
			case 1:
				fails[tx.TxID().String()] = true
			case 2:
				retries[tx.TxID().String()] = true
			}
		}
	}
	verdict := func(_ string, raw []byte) error {
		name := string(raw)
		if _, tx, _, err := transaction.ParseBeef(raw); err == nil && tx != nil {
			name = tx.TxID().String()
		}
		switch {
		case fails[name] || strings.HasSuffix(name, "/bad"):
			return errors.New("the manager raised")
		case retries[name]:
			return &pipeline.Error{Kind: pipeline.KindUnavailable, Err: errors.New("tracker")}
		}
		return nil
	}
	type state struct {
		cursors  map[string]float64
		order    map[string][]string
		attempts map[attemptKey]int
		skips    []attemptKey
		settled  map[pair]map[transaction.Outpoint]float64
		walks    map[pair]walkState
		gasp     Tally
		replay   Tally
	}
	run := func(serial bool) state {
		l := &ledger{cursors: map[string]float64{}, admitted: map[string]bool{}, order: map[string][]string{}, verdict: verdict, txs: txs}
		replay := map[string]bmodule.Replayer{}
		for _, tp := range replayTopics {
			replay[tp] = chainReplayer{}
		}
		s, _ := roundSyncer(Options{Peers: peers, Topics: topics, Client: &fakePeers{lists: lists, delay: time.Millisecond},
			Store: l, Submit: l, Held: l.held, Replay: replay, Concurrency: 4})
		st := state{gasp: newTally(), replay: newTally()}
		for range 7 {
			if serial {
				// The round as it was: for topic { for peer { Pull } }, then
				// for topic { for peer { Replay } }.
				for _, tp := range topics {
					for _, p := range peers {
						st.gasp.add(s.Pull(t.Context(), tp, p))
					}
				}
				for _, tp := range s.replayTopics() {
					for _, p := range peers {
						st.replay.add(s.Replay(t.Context(), tp, p))
					}
				}
				continue
			}
			r := s.newRound(t.Context())
			st.gasp.add(r.run("gasp", topics, func(tp string, p *peerRound) Tally { return s.pull(t.Context(), tp, p.peer, topicClient{p, tp}) }))
			st.replay.add(s.replayRound(t.Context(), r))
			r.end()
		}
		st.cursors, st.order, st.attempts, st.settled = l.cursors, l.order, s.attempts, s.settled
		st.skips = slices.Collect(maps.Keys(s.skipUntil))
		slices.SortFunc(st.skips, func(a, b attemptKey) int { return strings.Compare(a.peer+a.topic, b.peer+b.topic) })
		st.walks = map[pair]walkState{}
		for p, w := range s.walks {
			st.walks[p] = walkState{cursor: w.cursor, gaps: w.gaps}
		}
		return st
	}
	want, got := run(true), run(false)
	for name, pairOf := range map[string][2]any{
		"cursors": {want.cursors, got.cursors}, "order": {want.order, got.order}, "attempts": {want.attempts, got.attempts},
		"skips": {want.skips, got.skips}, "settled": {want.settled, got.settled}, "walks": {want.walks, got.walks},
		"GASP tally": {want.gasp, got.gasp}, "replay tally": {want.replay, got.replay},
	} {
		if !reflect.DeepEqual(pairOf[0], pairOf[1]) {
			t.Errorf("%s differ:\nserial    %v\nscheduled %v", name, pairOf[0], pairOf[1])
		}
	}
	// The scenario did what it says: objects skipped, cursors past them.
	if want.gasp.Objects["skipped"] != len(topics)*len(peers) || want.gasp.Objects["admitted"] != 2*len(topics) || len(want.skips) != len(replayTopics)*len(peers) {
		t.Fatalf("the scenario: %+v, %d replay skips", want.gasp, len(want.skips))
	}
	if c := want.cursors[peers[1]+" "+topics[0]]; c != 20 {
		t.Fatalf("a cursor: %v, want 20 (past the skipped object, before the one with no verdict)", c)
	}
}

// TestInheritKeepsTheRoundsPlace: the syncer of a host a reload replaces
// hands over its round. Stopped in a round, the next syncer does what was
// left; between rounds, only the topics added; and a walk's cursor is kept
// for a topic whose module was kept.
func TestInheritKeepsTheRoundsPlace(t *testing.T) {
	peer := "http://192.0.2.1:8280"
	topics := topicNames("tm_lab_", 4)
	more := append(slices.Clone(topics), "tm_lab_new")
	replay := map[string]bmodule.Replayer{"tm_bstore_a": chainReplayer{}, "tm_bstore_b": chainReplayer{}}

	// Stopped at the third topic of a round.
	ctx, cancel := context.WithCancel(t.Context())
	f := &fakePeers{on: func(_, topic string) {
		if topic == topics[2] {
			cancel()
		}
	}}
	a, _ := roundSyncer(Options{Peers: []string{peer}, Topics: topics, Client: f, RoundPerPeer: 1})
	a.Round(ctx)
	f2 := &fakePeers{}
	b, m := roundSyncer(Options{Peers: []string{peer}, Topics: more, Client: f2, RoundPerPeer: 1})
	b.Inherit(a, nil)
	if tally := b.Round(t.Context()); tally.Pulls != 3 || f2.pulled[topics[0]+" "+peer] != 0 || f2.pulled[topics[2]+" "+peer] != 1 || f2.pulled["tm_lab_new "+peer] != 1 {
		t.Fatalf("after a round stopped at its third topic: %+v, pulled %v", tally, f2.pulled)
	}
	if n := promtest.CollectAndCount(m.CatchupRound); n != 0 {
		t.Fatalf("a round that went on from another was observed as a whole one")
	}
	// The round after is a whole one again.
	if tally := b.Round(t.Context()); tally.Pulls != 5 {
		t.Fatalf("the round after: %+v", tally)
	}

	// Between rounds, with a walk part done: its cursor is kept for the
	// kept module's topic and dropped for the other.
	l := &ledger{cursors: map[string]float64{}, admitted: map[string]bool{}, order: map[string][]string{}, verdict: func(string, []byte) error { return nil }}
	c, _ := roundSyncer(Options{Peers: []string{peer}, Topics: topics, Client: &fakePeers{}, Replay: replay, Submit: l, ReplayRoundQuestions: 1})
	c.Round(t.Context()) // each walk stops after its first answer, at cursor 1
	c.lastOK[pair{topics[0], peer}] = time.Unix(1, 0)
	// What it remembers of objects: of a kept module's topic and of a
	// rebuilt one's.
	ka, kb := attemptKey{peer: peer, topic: "tm_bstore_a"}, attemptKey{peer: peer, topic: "tm_bstore_b"}
	kg := attemptKey{peer: peer, topic: topics[0]}
	c.attempts[ka], c.attempts[kb], c.attempts[kg] = 24, 24, 24
	c.skipUntil[ka], c.skipUntil[kb] = time.Now().Add(time.Hour), time.Now().Add(time.Hour)
	c.settled[pair{topics[0], peer}] = map[transaction.Outpoint]float64{{}: 1}
	f3 := &fakePeers{}
	d, _ := roundSyncer(Options{Peers: []string{peer}, Topics: more, Client: f3, Replay: replay, Submit: l, ReplayRoundQuestions: 1})
	d.Inherit(c, func(topic string) bool { return topic == "tm_bstore_a" })
	if w := d.walks[pair{"tm_bstore_a", peer}]; w == nil || w.cursor != 1 {
		t.Fatalf("the kept module's walk: %+v", w)
	}
	if w := d.walks[pair{"tm_bstore_b", peer}]; w != nil {
		t.Fatalf("the rebuilt module's walk was kept: %+v", w)
	}
	if !d.lastOK[pair{topics[0], peer}].Equal(time.Unix(1, 0)) {
		t.Fatal("the last ok pull was not handed over")
	}
	// A rebuilt module may decide differently: its objects start afresh.
	if d.attempts[ka] != 24 || len(d.attempts) != 1 || len(d.skipUntil) != 1 || d.skipUntil[ka].IsZero() || len(d.settled) != 0 {
		t.Fatalf("attempts %v, skips %v, settled %v: want the kept module's alone", d.attempts, d.skipUntil, d.settled)
	}
	l.order = map[string][]string{}
	if tally := d.Round(t.Context()); tally.Pulls != 1 || f3.pulled["tm_lab_new "+peer] != 1 {
		t.Fatalf("between rounds, one topic added: %+v, pulled %v", tally, f3.pulled)
	}
	// Only the rebuilt module's topic was walked, from its start.
	if len(l.order["tm_bstore_a"]) != 0 || len(l.order["tm_bstore_b"]) != 2 {
		t.Fatalf("walked after the reload: %v", l.order)
	}
}

// TestInheritInTheMiddleOfARound: a reload while a round waits on a slow
// peer. The old syncer is stopped and its round waited for (Done), so the
// next never pulls a topic the old one still has in hand; it then does what
// was left. If the old round does not end in time, what it has in hand is
// handed over as nothing and done again.
func TestInheritInTheMiddleOfARound(t *testing.T) {
	peer := "http://192.0.2.1:8280"
	topics := topicNames("tm_lab_", 6)
	for _, stuck := range []bool{false, true} {
		// The first two topics answer; the next two wait on the peer: until
		// the request's context ends, or (stuck) until let go, whatever the
		// context says.
		waiting := make(chan struct{}, 2)
		letGo := make(chan struct{})
		ctx, cancel := context.WithCancel(t.Context())
		f := &fakePeers{}
		f.on = func(_, topic string) {
			if topic == topics[0] || topic == topics[1] {
				return
			}
			waiting <- struct{}{}
			if stuck {
				<-letGo
				return
			}
			<-ctx.Done()
		}
		a, _ := roundSyncer(Options{Peers: []string{peer}, Topics: topics, Client: f, RoundPerPeer: 2})
		for _, tp := range topics {
			a.attempts[attemptKey{peer: peer, topic: tp}] = 12
		}
		go a.Round(ctx)
		<-waiting
		<-waiting
		if a.Done() == closed {
			t.Fatal("Done is closed in the middle of a round")
		}
		// The reload: stop the old syncer, wait for its round, hand over.
		cancel()
		ended := false
		select {
		case <-a.Done():
			ended = true
		case <-time.After(map[bool]time.Duration{false: 10 * time.Second, true: 50 * time.Millisecond}[stuck]):
		}
		if ended == stuck {
			t.Fatalf("stuck %v: the old round ended %v", stuck, ended)
		}
		f2 := &fakePeers{}
		b, _ := roundSyncer(Options{Peers: []string{peer}, Topics: topics, Client: f2, RoundPerPeer: 2})
		b.Inherit(a, nil)
		// In both cases the two topics done are done, and the four others
		// are pulled once each. Stuck, what the old syncer remembers of the
		// two it still has in hand is left behind.
		if want := map[bool]int{false: 6, true: 4}[stuck]; len(b.attempts) != want {
			t.Fatalf("stuck %v: %d topics' attempts handed over, want %d", stuck, len(b.attempts), want)
		}
		if tally := b.Round(t.Context()); tally.Pulls != 4 || f2.pulled[topics[0]+" "+peer] != 0 || f2.pulled[topics[1]+" "+peer] != 0 || f2.mostTopic != 1 {
			t.Fatalf("stuck %v: the round after the reload: %+v, pulled %v", stuck, tally, f2.pulled)
		}
		close(letGo)
		<-a.Done()
	}
}

package catchup

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-overlay-services/pkg/core/engine"
	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/overlay"
	"github.com/bsv-blockchain/go-sdk/overlay/lookup"
	"github.com/bsv-blockchain/go-sdk/transaction"
	bmodule "github.com/lightwebinc/bcommon/module"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/lightwebinc/overlay-engine/internal/metrics"
	"github.com/lightwebinc/overlay-engine/internal/pipeline"
)

func TestParseLookupAnswer(t *testing.T) {
	a, err := ParseLookupAnswer([]byte(`{"type":"output-list","outputs":[{"beef":[1,2,255],"outputIndex":3},{"beef":"AQI=","outputIndex":0,"context":[9]}]}`))
	if err != nil {
		t.Fatal(err)
	}
	if len(a.Outputs) != 2 || string(a.Outputs[0].Beef) != "\x01\x02\xff" || a.Outputs[0].OutputIndex != 3 || string(a.Outputs[1].Beef) != "\x01\x02" {
		t.Fatalf("outputs: %+v", a.Outputs)
	}
	h, ok := a.Result.([]bmodule.HydratedOutput)
	if !ok || len(h) != 2 || h[0].Context != nil || string(h[1].Context) != "\x09" {
		t.Fatalf("contexts: %#v", a.Result)
	}
	plain, err := ParseLookupAnswer([]byte(`{"type":"output-list","outputs":[]}`))
	if err != nil || plain.Result != nil || len(plain.Outputs) != 0 {
		t.Fatalf("empty: %+v %v", plain, err)
	}
	if f, err := ParseLookupAnswer([]byte(`{"type":"freeform","result":{"x":1}}`)); err != nil || f.Type != lookup.AnswerTypeFreeform {
		t.Fatalf("freeform: %+v %v", f, err)
	}
	for _, bad := range []string{`{"type":"other"}`, `{"type":"output-list","outputs":[{"beef":[256]}]}`, `{"type":"output-list","outputs":[{"beef":"!"}]}`, `[`} {
		if _, err := ParseLookupAnswer([]byte(bad)); err == nil {
			t.Errorf("%s: parsed", bad)
		}
	}
}

// fakeReplayer answers a scripted walk: each call the next answer; with
// ask, it first asks the peer one question (three at most in all).
type fakeReplayer struct {
	answers []*bmodule.ReplayAnswer
	err     error
	ask     bool
	calls   int
	cursors []any
	asked   []string
}

func (f *fakeReplayer) Replay(ctx context.Context, r *bmodule.ReplayRequest) (*bmodule.ReplayAnswer, error) {
	f.cursors = append(f.cursors, r.Cursor)
	if f.err != nil {
		return nil, f.err
	}
	if f.ask && len(f.asked) < 3 {
		if _, err := r.Ask(ctx, &lookup.LookupQuestion{Service: "ls_x", Query: []byte(`{"q":1}`)}); err != nil {
			f.asked = append(f.asked, err.Error())
			if !errors.Is(err, bmodule.ErrRefused) {
				return nil, fmt.Errorf("asking: %w", err)
			}
		} else {
			f.asked = append(f.asked, "ok")
		}
	}
	if f.calls >= len(f.answers) {
		return &bmodule.ReplayAnswer{Done: true}, nil
	}
	a := f.answers[f.calls]
	f.calls++
	return a, nil
}

// fakeSubmitter admits every object but those it refuses, records the
// order, and counts what it applied.
type fakeSubmitter struct {
	order   []string
	refuse  map[string]error
	applied map[string]bool
}

func (f *fakeSubmitter) Submit(_ context.Context, raw []byte, topics []string) (overlay.Steak, error) {
	name := string(raw)
	f.order = append(f.order, name)
	if err := f.refuse[name]; err != nil {
		return nil, err
	}
	f.applied[name] = true
	return overlay.Steak{topics[0]: &overlay.AdmittanceInstructions{OutputsToAdmit: []uint32{0}}}, nil
}

// fakeStore is the Store the syncer reads: nothing applied.
type fakeStore struct{}

func (fakeStore) GetLastInteraction(context.Context, string, string) (float64, error) { return 0, nil }
func (fakeStore) UpdateLastInteraction(context.Context, string, string, float64) error {
	return nil
}
func (fakeStore) FindOutputs(context.Context, []*transaction.Outpoint, string, *bool, bool) ([]*engine.Output, error) {
	return nil, nil
}
func (fakeStore) DoesAppliedTransactionExist(context.Context, *overlay.AppliedTransaction) (bool, error) {
	return false, nil
}

func obj(name string, after ...string) bmodule.ReplayObject {
	o := bmodule.ReplayObject{Txid: chainhash.Hash{byte(len(name)), name[0]}, BEEF: []byte(name), Kind: "token"}
	for _, a := range after {
		o.After = append(o.After, chainhash.Hash{byte(len(a)), a[0]})
	}
	return o
}

func replaySyncer(t *testing.T, peer string, r bmodule.Replayer, sub Submitter, roundQuestions int) (*Syncer, *metrics.Metrics) {
	t.Helper()
	m := metrics.New(nil)
	s := NewSyncer(Options{Peers: []string{peer}, Interval: time.Minute, Store: fakeStore{}, Submit: sub, Client: NewClient(5 * time.Second),
		Metrics: m, Log: slog.New(slog.NewTextHandler(io.Discard, nil)), Replay: map[string]bmodule.Replayer{"tm_bstore_x": r},
		ReplayRoundQuestions: roundQuestions})
	return s, m
}

// TestReplayWalk: a walk over three calls, the cursor passed back; objects
// submitted in the module's order; one whose After was not admitted waits;
// the walk is done and the round ok only when every object got a verdict.
func TestReplayWalk(t *testing.T) {
	peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"type":"output-list","outputs":[]}`)
	}))
	defer peer.Close()
	f := &fakeReplayer{ask: true, answers: []*bmodule.ReplayAnswer{
		{Objects: []bmodule.ReplayObject{obj("a"), obj("bb", "a")}, Cursor: 1, Questions: 2},
		{Objects: []bmodule.ReplayObject{obj("ccc"), obj("dddd", "ccc")}, Cursor: 2, Questions: 1, Gaps: 1},
		{Done: true, Questions: 1},
	}}
	sub := &fakeSubmitter{refuse: map[string]error{"ccc": &pipeline.Error{Kind: pipeline.KindUnavailable, Err: errors.New("tracker")}}, applied: map[string]bool{}}
	s, m := replaySyncer(t, peer.URL, f, sub, 0)
	tally := s.ReplayRound(t.Context())
	if strings.Join(sub.order, ",") != "a,bb,ccc" {
		t.Fatalf("submitted %v", sub.order)
	}
	if fmt.Sprint(f.cursors) != "[<nil> 1 2]" {
		t.Fatalf("cursors %v", f.cursors)
	}
	if tally.Results["incomplete"] != 1 || tally.Objects["admitted"] != 2 || tally.Objects["retry"] != 1 || tally.Objects["waiting"] != 1 {
		t.Fatalf("tally %+v", tally)
	}
	if got := testutil.ToFloat64(m.ReplayObjects.WithLabelValues("tm_bstore_x", "token", "waiting")); got != 1 {
		t.Fatalf("waiting %v", got)
	}
	if got := testutil.ToFloat64(m.ReplayGaps.WithLabelValues("tm_bstore_x", peer.URL)); got != 1 {
		t.Fatalf("gaps %v", got)
	}
	if got := testutil.ToFloat64(m.ReplayQuestions.WithLabelValues(peer.URL, "ok")); got != 3 {
		t.Fatalf("questions %v", got)
	}
	// The next round starts a new walk.
	f.answers, f.calls, f.cursors = nil, 0, nil
	if tally := s.ReplayRound(t.Context()); tally.Results["ok"] != 1 || fmt.Sprint(f.cursors) != "[<nil>]" {
		t.Fatalf("a new walk: %+v %v", tally, f.cursors)
	}
}

// TestReplayBudget: a walk past the round's question budget stops there,
// incomplete, and goes on from its cursor next round.
func TestReplayBudget(t *testing.T) {
	var answers []*bmodule.ReplayAnswer
	for i := range 10 {
		answers = append(answers, &bmodule.ReplayAnswer{Cursor: i + 1, Questions: 3})
	}
	f := &fakeReplayer{answers: answers}
	s, _ := replaySyncer(t, "http://127.0.0.1:1", f, &fakeSubmitter{applied: map[string]bool{}}, 7)
	if tally := s.ReplayRound(t.Context()); tally.Results["incomplete"] != 1 || f.calls != 3 {
		t.Fatalf("first round: %+v after %d calls", tally, f.calls)
	}
	s.ReplayRound(t.Context())
	if fmt.Sprint(f.cursors[3]) != "3" {
		t.Fatalf("the second round did not go on from the cursor: %v", f.cursors)
	}
}

// TestReplayErrors: a refused question is the module's to handle; a peer
// that does not answer is peer-error; a replayer that fails is error; one
// that neither asks nor answers and is not done is stopped.
func TestReplayErrors(t *testing.T) {
	var status atomic.Int32
	status.Store(400)
	peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(int(status.Load()))
		_, _ = io.WriteString(w, `{"error":"this host does not carry crypt x"}`)
	}))
	defer peer.Close()
	f := &fakeReplayer{ask: true}
	s, m := replaySyncer(t, peer.URL, f, &fakeSubmitter{applied: map[string]bool{}}, 0)
	if tally := s.ReplayRound(t.Context()); tally.Results["ok"] != 1 || !strings.Contains(f.asked[0], "does not carry") {
		t.Fatalf("refused: %+v %v", tally, f.asked)
	}
	if got := testutil.ToFloat64(m.ReplayQuestions.WithLabelValues(peer.URL, "refused")); got != 1 {
		t.Fatalf("refused questions %v", got)
	}
	status.Store(503)
	if tally := s.ReplayRound(t.Context()); tally.Results["peer-error"] != 1 {
		t.Fatalf("peer error: %+v %v", tally, f.asked)
	}
	f.err = errors.New("index not restored")
	if tally := s.ReplayRound(t.Context()); tally.Results["error"] != 1 {
		t.Fatalf("error: %+v", tally)
	}
	stuck := &fakeReplayer{answers: []*bmodule.ReplayAnswer{{Cursor: 1}}}
	s2, _ := replaySyncer(t, "http://127.0.0.1:1", stuck, &fakeSubmitter{applied: map[string]bool{}}, 0)
	if tally := s2.ReplayRound(t.Context()); tally.Results["error"] != 1 || stuck.calls != 1 {
		t.Fatalf("stuck: %+v", tally)
	}
	none := &fakeReplayer{err: bmodule.ErrNoReplay}
	s3, _ := replaySyncer(t, "http://127.0.0.1:1", none, &fakeSubmitter{applied: map[string]bool{}}, 0)
	if tally := s3.ReplayRound(t.Context()); tally.Results["ok"] != 1 {
		t.Fatalf("not replayed: %+v", tally)
	}
}

// TestReplaySkip: an object that fails in five walks is not submitted
// again for an hour, counted skipped.
func TestReplaySkip(t *testing.T) {
	failing := &fakeSubmitter{refuse: map[string]error{"bad": errors.New("manager raised")}, applied: map[string]bool{}}
	f := &fakeReplayer{}
	s, m := replaySyncer(t, "http://127.0.0.1:1", f, failing, 0)
	for range 7 {
		f.answers, f.calls = []*bmodule.ReplayAnswer{{Objects: []bmodule.ReplayObject{obj("bad")}, Done: true, Questions: 1}}, 0
		s.ReplayRound(t.Context())
	}
	if n := strings.Count(strings.Join(failing.order, ","), "bad"); n != 5 {
		t.Fatalf("submitted %d times", n)
	}
	if got := testutil.ToFloat64(m.ReplayObjects.WithLabelValues("tm_bstore_x", "token", "skipped")); got != 2 {
		t.Fatalf("skipped %v", got)
	}
}

// TestReplayHold: a replayed object waits for the catch-up hold; the walk
// submits it once the bridge's pressure ends.
func TestReplayHold(t *testing.T) {
	f := &fakeReplayer{answers: []*bmodule.ReplayAnswer{{Objects: []bmodule.ReplayObject{obj("a")}, Done: true, Questions: 1}}}
	sub := &fakeSubmitter{applied: map[string]bool{}}
	s, _ := replaySyncer(t, "http://127.0.0.1:1", f, sub, 0)
	g, gm := testGate(t, GateOptions{MaxHold: time.Minute})
	s.o.Gate = g
	g.Observe(load(0, 0))
	g.Observe(load(0, 80))
	done := make(chan Tally, 1)
	go func() { done <- s.ReplayRound(t.Context()) }()
	select {
	case tally := <-done:
		t.Fatalf("the walk ended while held: %+v", tally)
	case <-time.After(200 * time.Millisecond):
	}
	for range holdReleaseReads {
		g.Observe(load(0, 0))
	}
	select {
	case tally := <-done:
		if tally.Objects["admitted"] != 1 || strings.Join(sub.order, ",") != "a" {
			t.Fatalf("after the hold: %+v %v", tally, sub.order)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("still held after the pressure ended")
	}
	if got := testutil.ToFloat64(gm.CatchupHeld.WithLabelValues("replay")); got != 1 {
		t.Fatalf("held_total %v", got)
	}
}

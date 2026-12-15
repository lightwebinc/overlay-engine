package catchup

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-overlay-services/pkg/core/engine"
	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/overlay"
	"github.com/bsv-blockchain/go-sdk/transaction"
	bmodule "github.com/lightwebinc/bcommon/module"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/lightwebinc/overlay-engine/internal/metrics"
	"github.com/lightwebinc/overlay-engine/internal/safe"
)

// panicStore panics on the first read of every pull.
type panicStore struct{ calls atomic.Int32 } // two topics are pulled at once

func (p *panicStore) GetLastInteraction(context.Context, string, string) (float64, error) {
	p.calls.Add(1)
	panic("boom")
}
func (*panicStore) UpdateLastInteraction(context.Context, string, string, float64) error { return nil }
func (*panicStore) FindOutputs(context.Context, []*transaction.Outpoint, string, *bool, bool) ([]*engine.Output, error) {
	return nil, nil
}
func (*panicStore) DoesAppliedTransactionExist(context.Context, *overlay.AppliedTransaction) (bool, error) {
	return false, nil
}

// A pull that panics counts an error and is reported; the round goes on to
// the next topic instead of ending the host.
func TestPullPanicDoesNotEndTheRound(t *testing.T) {
	m := metrics.New([]string{"tm_a", "tm_b"})
	m.PresetGASP([]string{"http://peer"}, []string{"tm_a", "tm_b"})
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	st := &panicStore{}
	s := NewSyncer(Options{Peers: []string{"http://peer"}, Topics: []string{"tm_a", "tm_b"}, Interval: time.Minute, Concurrency: 1,
		Store: st, Client: NewClient(time.Second), Metrics: m, Log: log,
		Guard: &safe.Guard{Log: log, Panics: m.Panics}})
	tally := s.Round(context.Background())
	if st.calls.Load() != 2 || tally.Pulls != 2 || tally.Results["error"] != 2 {
		t.Fatalf("calls %d, tally %+v", st.calls.Load(), tally)
	}
	if got := testutil.ToFloat64(m.Panics.WithLabelValues(safe.Host, "gasp")); got != 2 {
		t.Fatalf("counted %v", got)
	}
	if got := testutil.ToFloat64(m.GASPSyncs.WithLabelValues("http://peer", "error")); got != 2 {
		t.Fatalf("gasp_syncs_total error = %v", got)
	}
}

// panicSubmit is a pipeline that panics on every object.
type panicSubmit struct{ calls int }

func (p *panicSubmit) Submit(context.Context, []byte, []string) (overlay.Steak, error) {
	p.calls++
	panic("poison")
}

// quietStore answers nothing held and nothing applied.
type quietStore struct{ panicStore }

func (*quietStore) GetLastInteraction(context.Context, string, string) (float64, error) {
	return 0, nil
}

func poisonSyncer(st Store) (*Syncer, *panicSubmit, *metrics.Metrics) {
	m := metrics.New([]string{"tm_a"})
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	sub := &panicSubmit{}
	return NewSyncer(Options{Peers: []string{"http://peer"}, Topics: []string{"tm_a"}, Interval: time.Minute, Concurrency: 1,
		Store: st, Submit: sub, Client: NewClient(time.Second), Metrics: m, Log: log,
		Guard: &safe.Guard{Log: log, Panics: m.Panics}}), sub, m
}

// An object whose admission panics is a failed attempt, counted like any
// other failure, so after five rounds the cursor passes it: it cannot hold
// its topic for ever.
func TestPoisonObjectIsSkipped(t *testing.T) {
	s, sub, m := poisonSyncer(&quietStore{})
	obj := &missingTx{txid: chainhash.Hash{7}, raw: []byte("beef"), tx: transaction.NewTransaction()}
	var got []outcome
	for range 5 { // the admit loop of five rounds
		o, err := s.admit(context.Background(), "tm_a", obj, nil)
		if o != failed || err == nil {
			t.Fatalf("admit: %q %v", o, err)
		}
		got = append(got, s.account("tm_a", "http://peer", obj, o, err))
	}
	want := []outcome{failed, failed, failed, failed, skipped}
	if !slices.Equal(got, want) {
		t.Fatalf("outcomes %v, want %v", got, want)
	}
	if !skipped.decided() {
		t.Fatal("a skipped object must let the cursor pass")
	}
	if sub.calls != 5 || testutil.ToFloat64(m.Panics.WithLabelValues(safe.Host, "gasp")) != 5 {
		t.Fatalf("calls %d, counted %v", sub.calls, testutil.ToFloat64(m.Panics.WithLabelValues(safe.Host, "gasp")))
	}
}

// The same for a replayed object: failed in five walks, then not submitted.
func TestPoisonReplayObjectIsSkipped(t *testing.T) {
	s, sub, m := poisonSyncer(&quietStore{})
	objs := []bmodule.ReplayObject{{Txid: chainhash.Hash{9}, BEEF: []byte("beef"), Kind: "token"}}
	for walk := 1; walk <= 6; walk++ {
		tally := newTally()
		// Undecided while it fails, five walks; then skipped, not submitted.
		if undecided := s.submitReplay(context.Background(), "tm_r", "http://peer", objs, &tally); undecided != (walk <= 5) {
			t.Fatalf("walk %d: undecided = %v", walk, undecided)
		}
	}
	if sub.calls != 5 {
		t.Fatalf("submitted %d times, want 5 and then skipped", sub.calls)
	}
	if got := testutil.ToFloat64(m.ReplayObjects.WithLabelValues("tm_r", "token", "skipped")); got != 1 {
		t.Fatalf("skipped counted %v, want 1 (the sixth walk)", got)
	}
	if got := testutil.ToFloat64(m.Panics.WithLabelValues(safe.Host, "replay")); got != 5 {
		t.Fatalf("counted %v", got)
	}
}

// A fetch worker that panics fails its own object and nothing else.
func TestFetchPanicFailsTheObject(t *testing.T) {
	s, _, m := poisonSyncer(&appliedPanics{})
	obj := &missingTx{txid: chainhash.Hash{8}, outs: []transaction.Outpoint{{Txid: chainhash.Hash{8}}}}
	s.fetchRecovered(context.Background(), nil, nil, "tm_a", "http://peer", obj)
	var pe *safe.PanicError
	if obj.early != failed || !errors.As(obj.err, &pe) {
		t.Fatalf("early %q err %v", obj.early, obj.err)
	}
	if got := testutil.ToFloat64(m.Panics.WithLabelValues(safe.Host, "gasp")); got != 1 {
		t.Fatalf("counted %v", got)
	}
	// The admit loop then takes the early outcome without submitting.
	if o, _ := s.admit(context.Background(), "tm_a", obj, nil); o != failed {
		t.Fatalf("admit after a failed fetch: %q", o)
	}
}

// appliedPanics panics on the fetch's first read.
type appliedPanics struct{ quietStore }

func (*appliedPanics) DoesAppliedTransactionExist(context.Context, *overlay.AppliedTransaction) (bool, error) {
	panic("boom")
}

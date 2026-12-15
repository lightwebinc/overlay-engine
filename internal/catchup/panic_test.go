package catchup

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-overlay-services/pkg/core/engine"
	"github.com/bsv-blockchain/go-sdk/overlay"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/lightwebinc/overlay-engine/internal/metrics"
	"github.com/lightwebinc/overlay-engine/internal/safe"
)

// panicStore panics on the first read of every pull.
type panicStore struct{ calls int }

func (p *panicStore) GetLastInteraction(context.Context, string, string) (float64, error) {
	p.calls++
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
	if st.calls != 2 || tally.Pulls != 2 || tally.Results["error"] != 2 {
		t.Fatalf("calls %d, tally %+v", st.calls, tally)
	}
	if got := testutil.ToFloat64(m.Panics.WithLabelValues(safe.Host, "gasp")); got != 2 {
		t.Fatalf("counted %v", got)
	}
	if got := testutil.ToFloat64(m.GASPSyncs.WithLabelValues("http://peer", "error")); got != 2 {
		t.Fatalf("gasp_syncs_total error = %v", got)
	}
}

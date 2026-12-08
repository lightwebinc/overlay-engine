package integration

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"

	"github.com/lightwebinc/overlay-engine/internal/catchup"
	"github.com/lightwebinc/overlay-engine/internal/config"
	"github.com/lightwebinc/overlay-engine/internal/testutil"
)

// fakeBridge serves the overlay-bridge series the catch-up hold reads.
type fakeBridge struct {
	shed, depth atomic.Int64
	*httptest.Server
}

func newFakeBridge(t *testing.T) *fakeBridge {
	b := &fakeBridge{}
	b.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprintf(w, "overlay_bridge_feed_total{outcome=\"shed\"} %d\noverlay_bridge_engine_queue_depth %d\noverlay_bridge_engine_queue_capacity 256\n",
			b.shed.Load(), b.depth.Load())
	}))
	t.Cleanup(b.Close)
	return b
}

func holdConfig(url string, maxHold time.Duration) func(*config.Config) {
	return func(c *config.Config) {
		c.GASPShedURL, c.CatchupHold, c.CatchupHoldFill, c.CatchupHoldMax, c.CatchupHoldPoll = url, true, 0.5, maxHold, time.Second
	}
}

// roundAsync runs one catch-up round of r and answers its tally.
func roundAsync(t *testing.T, r *rig) <-chan catchup.Tally {
	done := make(chan catchup.Tally, 1)
	go func() { done <- r.h.Syncer.Round(t.Context()) }()
	return done
}

// TestCatchUpHold: while b's bridge sheds, b's catch-up round holds the
// object it found missing (nothing admitted, the hold counted); once the
// bridge is quiet for three reads the round admits it. With pressure that
// never ends, a hold lasts OVERLAY_CATCHUP_HOLD_MAX_SECONDS at most. An
// unreachable bridge, no URL, or the hold turned off: no hold.
func TestCatchUpHold(t *testing.T) {
	f := testutil.NewFixture(t, 0x65)
	hdr := testutil.NewHeaders(200, map[uint32]chainhash.Hash{testutil.SourceHeight: f.Root()})
	t.Cleanup(hdr.Close)
	a := gaspRig(t, hdr, topics, []string{"anytx"}, nil)
	mustSubmit(t, a, "tm_a", testutil.BEEF(t, f.Spend(t, 0)))

	bridge := newFakeBridge(t)
	b := gaspRigWith(t, hdr, topics, []string{"anytx"}, []string{a.srv.URL}, holdConfig(bridge.URL, time.Minute))
	if b.h.Gate == nil {
		t.Fatal("no gate with OVERLAY_GASP_SHED_URL set")
	}
	b.h.Gate.Poll(t.Context()) // baseline
	bridge.shed.Add(40)
	b.h.Gate.Poll(t.Context()) // a shed burst: hold
	if got := metric(t, b, "overlay_go_catchup_hold_state"); got != "1" {
		t.Fatalf("hold state %s", got)
	}
	done := roundAsync(t, b)
	select {
	case tally := <-done:
		t.Fatalf("the round ended while the bridge shed: %+v", tally)
	case <-time.After(500 * time.Millisecond):
	}
	if len(utxos(t, b, "tm_a")) != 0 {
		t.Fatal("admitted while held")
	}
	for range 3 {
		b.h.Gate.Poll(t.Context())
	}
	select {
	case tally := <-done:
		if tally.Objects["admitted"] != 1 || tally.Results["ok"] != 2 {
			t.Fatalf("round after the hold: %+v", tally)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the round stayed held after the bridge went quiet")
	}
	if ua, ub := utxos(t, a, "tm_a"), utxos(t, b, "tm_a"); !slices.Equal(ua, ub) {
		t.Fatalf("after the hold:\na %v\nb %v", ua, ub)
	}
	if got := metric(t, b, `overlay_go_catchup_held_total{kind="gasp"}`); got != "1" {
		t.Fatalf("held_total %s", got)
	}
	if got := metric(t, b, "overlay_go_catchup_hold_state"); got != "0" {
		t.Fatalf("hold state after %s", got)
	}

	// The maximum hold: the queue stays full, the round still ends.
	mustSubmit(t, a, "tm_a", testutil.BEEF(t, f.Spend(t, 1)))
	c := gaspRigWith(t, hdr, topics, []string{"anytx"}, []string{a.srv.URL}, holdConfig(bridge.URL, 400*time.Millisecond))
	bridge.depth.Store(250)
	c.h.Gate.Poll(t.Context())
	start := time.Now()
	select {
	case tally := <-roundAsync(t, c):
		if took := time.Since(start); took < 400*time.Millisecond || tally.Objects["admitted"] != 2 {
			t.Fatalf("round under endless pressure: %v %+v", took, tally)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("held past the maximum")
	}
	if got := metric(t, c, "overlay_go_catchup_hold_maxed_total"); got != "1" {
		t.Fatalf("maxed %s", got)
	}
	if got := metric(t, c, "overlay_go_catchup_hold_state"); got != "2" {
		t.Fatalf("hold state after the maximum %s", got)
	}

	// No effect: an unreachable bridge, no URL, the hold off.
	gone := httptest.NewServer(http.NotFoundHandler())
	gone.Close()
	d := gaspRigWith(t, hdr, topics, []string{"anytx"}, []string{a.srv.URL}, holdConfig(gone.URL, time.Minute))
	d.h.Gate.Poll(t.Context())
	select {
	case tally := <-roundAsync(t, d):
		if tally.Objects["admitted"] != 2 {
			t.Fatalf("unreachable bridge: %+v", tally)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("held with the bridge unreachable")
	}
	if got := metric(t, d, "overlay_go_catchup_hold_signal_errors_total"); got != "1" {
		t.Fatalf("signal errors %s", got)
	}
	if e := gaspRig(t, hdr, topics, []string{"anytx"}, []string{a.srv.URL}); e.h.Gate != nil {
		t.Fatal("a gate without OVERLAY_GASP_SHED_URL")
	}
	off := gaspRigWith(t, hdr, topics, []string{"anytx"}, []string{a.srv.URL}, func(c *config.Config) {
		holdConfig(bridge.URL, time.Minute)(c)
		c.CatchupHold = false
	})
	if off.h.Gate != nil {
		t.Fatal("a gate with OVERLAY_CATCHUP_HOLD=false")
	}
}

package catchup

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	ptest "github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/lightwebinc/overlay-engine/internal/metrics"
)

const bridgeBody = `# HELP overlay_bridge_feed_total x
overlay_bridge_feed_total{outcome="shed"} %d
overlay_bridge_feed_total{outcome="submitted"} 898746
overlay_bridge_engine_queue_depth %d
overlay_bridge_engine_queue_capacity 256
overlay_bridge_engine_queue_bytes %d
overlay_bridge_engine_queue_bytes_capacity %d
overlay_bridge_engine_queue_wait_seconds_sum 3.5
`

func TestParseBridgeLoad(t *testing.T) {
	l := ParseBridgeLoad(fmt.Appendf(nil, bridgeBody, 1274, 64, 900, 1000))
	if !l.HasShed || !l.HasQueue || l.Shed != 1274 || l.Depth != 64 || l.Capacity != 256 || l.Bytes != 900 || l.BytesCap != 1000 {
		t.Fatalf("%+v", l)
	}
	if f := l.Fill(); f != 0.9 { // bytes bind before depth
		t.Fatalf("fill %v", f)
	}
	if f := ParseBridgeLoad(fmt.Appendf(nil, bridgeBody, 0, 128, 900, 0)).Fill(); f != 0.5 { // no byte bound
		t.Fatalf("fill without a byte bound %v", f)
	}
	// An older bridge: the shed counter only.
	old := ParseBridgeLoad([]byte("overlay_bridge_feed_total{outcome=\"shed\"} 3\n"))
	if !old.HasShed || old.HasQueue || old.Fill() != 0 {
		t.Fatalf("%+v", old)
	}
}

func testGate(t *testing.T, o GateOptions) (*Gate, *metrics.Metrics) {
	t.Helper()
	m := metrics.New(nil)
	o.Metrics = m
	o.Log = slog.New(slog.NewTextHandler(io.Discard, nil))
	return NewGate(o), m
}

func load(shed, depth float64) *BridgeLoad {
	return &BridgeLoad{Shed: shed, Depth: depth, Capacity: 100, HasShed: true, HasQueue: true}
}

func (g *Gate) held() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.pressured && !g.forced
}

func TestGateObserve(t *testing.T) {
	g, m := testGate(t, GateOptions{})
	steps := []struct {
		l    *BridgeLoad
		held bool
		why  string
	}{
		{load(10, 0), false, "first read: a baseline, not a rise"},
		{load(10, 10), false, "quiet"},
		{load(12, 10), true, "a shed since the last read"},
		{load(12, 10), true, "1 clear read"},
		{load(12, 20), true, "2 clear reads"},
		{load(12, 40), true, "between the marks: the count restarts"},
		{load(12, 10), true, "1 clear read"},
		{load(12, 10), true, "2 clear reads"},
		{load(12, 10), false, "3 clear reads: released"},
		{load(12, 50), true, "half full"},
		{load(12, 10), true, "1 clear read"},
		{nil, false, "unreadable: open"},
		{load(12, 0), false, "after a lost signal, a new baseline"},
		{load(3, 0), false, "a counter that fell (bridge restart): a new baseline"},
		{load(4, 0), true, "then a rise holds"},
	}
	for i, s := range steps {
		g.Observe(s.l)
		if g.held() != s.held {
			t.Fatalf("step %d (%s): held %v", i, s.why, g.held())
		}
	}
	if got := ptest.ToFloat64(m.CatchupHoldState); got != 1 {
		t.Fatalf("state %v", got)
	}
}

func TestGateWait(t *testing.T) {
	var nilGate *Gate
	if err := nilGate.Wait(t.Context(), "gasp"); err != nil {
		t.Fatal(err)
	}
	g, m := testGate(t, GateOptions{MaxHold: time.Minute})
	if err := g.Wait(t.Context(), "gasp"); err != nil { // open: no wait
		t.Fatal(err)
	}
	g.Observe(load(0, 0))
	g.Observe(load(5, 0))
	done := make(chan error, 1)
	go func() { done <- g.Wait(t.Context(), "replay") }()
	select {
	case err := <-done:
		t.Fatalf("returned while held: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	for range holdReleaseReads {
		g.Observe(load(5, 0))
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("still held after the pressure ended")
	}
	if n := ptest.ToFloat64(m.CatchupHeld.WithLabelValues("replay")); n != 1 {
		t.Fatalf("held_total %v", n)
	}
	if s := ptest.ToFloat64(m.CatchupHeldSeconds.WithLabelValues("replay")); s < 0.1 {
		t.Fatalf("held seconds %v", s)
	}
	if n := ptest.ToFloat64(m.CatchupHeld.WithLabelValues("gasp")); n != 0 {
		t.Fatalf("gasp held_total %v (an open gate counts nothing)", n)
	}

	// A cancelled wait returns its context's error.
	g.Observe(load(6, 0))
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if err := g.Wait(ctx, "gasp"); err == nil {
		t.Fatal("a cancelled wait returned nil")
	}
}

// TestGateMaxHold: a hold never outlasts MaxHold; the gate then stays open
// under pressure until the pressure ends, and the next pressure holds anew.
func TestGateMaxHold(t *testing.T) {
	g, m := testGate(t, GateOptions{MaxHold: 200 * time.Millisecond})
	g.Observe(load(0, 0))
	g.Observe(load(1, 90))
	start := time.Now()
	if err := g.Wait(t.Context(), "gasp"); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(start); took < 200*time.Millisecond || took > 2*time.Second {
		t.Fatalf("held %v, want about the 200ms bound", took)
	}
	if ptest.ToFloat64(m.CatchupHoldMaxed) != 1 || ptest.ToFloat64(m.CatchupHoldState) != 2 {
		t.Fatalf("maxed %v state %v", ptest.ToFloat64(m.CatchupHoldMaxed), ptest.ToFloat64(m.CatchupHoldState))
	}
	// Still under pressure: open, no wait.
	g.Observe(load(2, 90))
	start = time.Now()
	if err := g.Wait(t.Context(), "gasp"); err != nil || time.Since(start) > 50*time.Millisecond {
		t.Fatalf("forced open waited %v (%v)", time.Since(start), err)
	}
	// The pressure ends, then returns: a new hold.
	for range holdReleaseReads {
		g.Observe(load(2, 0))
	}
	g.Observe(load(3, 0))
	if !g.held() {
		t.Fatal("a new pressure after the release does not hold")
	}
}

// TestGatePoll: the gate reads a bridge's /metrics; an unreachable or
// unreadable bridge holds nothing.
func TestGatePoll(t *testing.T) {
	var shed, depth atomic.Int64
	bridge := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprintf(w, bridgeBody, shed.Load(), depth.Load(), 0, 0)
	}))
	t.Cleanup(bridge.Close)
	g, m := testGate(t, GateOptions{URL: bridge.URL})
	g.Poll(t.Context())
	depth.Store(200)
	g.Poll(t.Context())
	if !g.held() || ptest.ToFloat64(m.CatchupBridgeFill) != 200.0/256 {
		t.Fatalf("held %v fill %v", g.held(), ptest.ToFloat64(m.CatchupBridgeFill))
	}
	bridge.Close()
	g.Poll(t.Context())
	if g.held() || ptest.ToFloat64(m.CatchupHoldSignalErrors) != 1 {
		t.Fatalf("unreachable: held %v errors %v", g.held(), ptest.ToFloat64(m.CatchupHoldSignalErrors))
	}
	// Not a bridge: no series, open.
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("up 1\n")) }))
	t.Cleanup(other.Close)
	g2, m2 := testGate(t, GateOptions{URL: other.URL})
	g2.Poll(t.Context())
	if g2.held() || ptest.ToFloat64(m2.CatchupHoldSignalErrors) != 1 {
		t.Fatal("a body without the bridge's series was not an error")
	}
}

package catchup

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lightwebinc/overlay-engine/internal/metrics"
)

// Defaults of GateOptions.
const (
	DefaultHoldFill     = 0.5
	DefaultHoldMax      = 5 * time.Minute
	DefaultHoldPoll     = time.Second
	holdReleaseReads    = 3 // clear reads in a row before a hold ends
	holdStateOpen       = 0
	holdStateHolding    = 1
	holdStateForcedOpen = 2
)

// GateOptions configure a Gate.
type GateOptions struct {
	// URL is the bridge's /metrics on this host (OVERLAY_GASP_SHED_URL).
	URL string
	// Fill is the engine queue's fill (depth over capacity, or bytes over
	// the byte bound when the bridge has one) at which catch-up holds; it
	// resumes once the fill is below half of it and no shed was seen for
	// holdReleaseReads reads in a row.
	Fill float64
	// MaxHold bounds one hold: past it the gate opens until the pressure
	// ends, so catch-up never waits for ever.
	MaxHold time.Duration
	// Poll is how often the bridge is read.
	Poll    time.Duration
	Client  *http.Client
	Metrics *metrics.Metrics
	Log     *slog.Logger
}

// Gate holds catch-up's admissions (GASP pulls and ordered replay) while
// this host's bridge is under pressure: it shed a delivery since the last
// read, or its engine queue is at least Fill full. Catch-up and the lane
// take the same per-topic lock, so a catch-up admission during a shed burst
// slows the live admissions and sheds more (an overload collapse, as
// measured). The gate fails open: an unreadable bridge holds nothing.
type Gate struct {
	o GateOptions

	mu         sync.Mutex
	pressured  bool      // the last reads say hold
	forced     bool      // a hold reached MaxHold: open until the pressure ends
	holdStart  time.Time // when a submission first waited in this hold
	clearReads int
	lastShed   float64 // -1 before the first read
	warned     bool
	changed    chan struct{} // closed and replaced when the gate opens
}

// NewGate builds a gate; Run (or Poll) feeds it.
func NewGate(o GateOptions) *Gate {
	if o.Fill <= 0 || o.Fill > 1 {
		o.Fill = DefaultHoldFill
	}
	if o.MaxHold <= 0 {
		o.MaxHold = DefaultHoldMax
	}
	if o.Poll <= 0 {
		o.Poll = DefaultHoldPoll
	}
	if o.Client == nil {
		o.Client = &http.Client{Timeout: 2 * time.Second}
	}
	if o.Log == nil {
		o.Log = slog.Default()
	}
	g := &Gate{o: o, lastShed: -1, changed: make(chan struct{})}
	g.setState()
	return g
}

// Run reads the bridge every Poll until ctx ends.
func (g *Gate) Run(ctx context.Context) {
	t := time.NewTicker(g.o.Poll)
	defer t.Stop()
	for {
		g.Poll(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// BridgeLoad is what one read of the bridge's /metrics says.
type BridgeLoad struct {
	Shed              float64 // overlay_bridge_feed_total{outcome="shed"}
	Depth, Capacity   float64 // overlay_bridge_engine_queue_depth, _capacity
	Bytes, BytesCap   float64 // overlay_bridge_engine_queue_bytes, _bytes_capacity
	HasShed, HasQueue bool
}

// Fill is the queue's fill: the larger of depth over capacity and bytes
// over the byte bound (when the bridge has one).
func (l BridgeLoad) Fill() float64 {
	f := 0.0
	if l.HasQueue && l.Capacity > 0 {
		f = l.Depth / l.Capacity
	}
	if l.BytesCap > 0 {
		f = max(f, l.Bytes/l.BytesCap)
	}
	return f
}

// Poll reads the bridge once and moves the gate.
func (g *Gate) Poll(ctx context.Context) {
	l, err := g.read(ctx)
	if err != nil {
		g.o.Metrics.CatchupHoldSignalErrors.Inc()
		g.mu.Lock()
		if !g.warned {
			g.o.Log.Warn("catch-up hold: the bridge's metrics are unreadable; not holding (logged once)", "url", g.o.URL, "err", err)
			g.warned = true
		}
		g.mu.Unlock()
		g.Observe(nil)
		return
	}
	g.Observe(&l)
}

// Observe moves the gate on one read; nil is a failed read, which opens it.
func (g *Gate) Observe(l *BridgeLoad) {
	g.mu.Lock()
	defer g.mu.Unlock()
	defer g.setState()
	if l == nil {
		g.lastShed = -1
		g.release("signal lost")
		return
	}
	fill := l.Fill()
	g.o.Metrics.CatchupBridgeFill.Set(fill)
	rose := false
	if l.HasShed {
		rose = g.lastShed >= 0 && l.Shed > g.lastShed // a fall is a bridge restart: a new baseline
		g.lastShed = l.Shed
	}
	switch {
	case rose || fill >= g.o.Fill:
		if !g.pressured {
			g.o.Log.Info("catch-up hold: the bridge is under pressure; catch-up admissions wait", "shed", rose, "fill", fill)
		}
		g.pressured = true
		g.clearReads = 0
	case fill < g.o.Fill/2:
		g.clearReads++
		if g.clearReads >= holdReleaseReads {
			g.release("pressure ended")
		}
	default:
		g.clearReads = 0 // between the marks: keep the state
	}
}

// release opens the gate (mu held).
func (g *Gate) release(why string) {
	if !g.pressured {
		return
	}
	g.o.Log.Info("catch-up hold: released", "why", why)
	g.pressured, g.forced, g.holdStart, g.clearReads = false, false, time.Time{}, 0
	close(g.changed)
	g.changed = make(chan struct{})
}

func (g *Gate) setState() {
	s := holdStateOpen
	switch {
	case g.pressured && g.forced:
		s = holdStateForcedOpen
	case g.pressured:
		s = holdStateHolding
	}
	g.o.Metrics.CatchupHoldState.Set(float64(s))
}

// Wait returns once a catch-up admission of kind (gasp or replay) may go,
// or with ctx's error. A nil gate never waits.
func (g *Gate) Wait(ctx context.Context, kind string) error {
	if g == nil {
		return nil
	}
	start := time.Now()
	waited := false
	defer func() {
		if waited {
			g.o.Metrics.CatchupHeld.WithLabelValues(kind).Inc()
			g.o.Metrics.CatchupHeldSeconds.WithLabelValues(kind).Add(time.Since(start).Seconds())
		}
	}()
	for {
		g.mu.Lock()
		if !g.pressured || g.forced {
			g.mu.Unlock()
			return nil
		}
		now := time.Now()
		if g.holdStart.IsZero() {
			g.holdStart = now
		}
		left := g.o.MaxHold - now.Sub(g.holdStart)
		if left <= 0 {
			g.forced = true
			g.setState()
			g.o.Metrics.CatchupHoldMaxed.Inc()
			g.o.Log.Warn("catch-up hold: held for the maximum; catch-up resumes under pressure until it ends", "max", g.o.MaxHold)
			g.mu.Unlock()
			return nil
		}
		ch := g.changed
		g.mu.Unlock()
		waited = true
		timer := time.NewTimer(left)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-ch:
		case <-timer.C:
		}
		timer.Stop()
	}
}

func (g *Gate) read(ctx context.Context) (BridgeLoad, error) {
	ctx, cancel := context.WithTimeout(ctx, g.o.Poll+time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, g.o.URL, nil)
	if err != nil {
		return BridgeLoad{}, err
	}
	resp, err := g.o.Client.Do(req)
	if err != nil {
		return BridgeLoad{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return BridgeLoad{}, &httpStatus{resp.StatusCode}
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return BridgeLoad{}, err
	}
	l := ParseBridgeLoad(body)
	if !l.HasShed && !l.HasQueue {
		return l, errNoShedSeries
	}
	return l, nil
}

// ParseBridgeLoad reads the shed counter and the engine queue gauges from a
// Prometheus text exposition of overlay-bridge.
func ParseBridgeLoad(body []byte) BridgeLoad {
	var l BridgeLoad
	sc := bufio.NewScanner(bytes.NewReader(body))
	sc.Buffer(make([]byte, 64<<10), 1<<20)
	for sc.Scan() {
		line := sc.Text()
		if !strings.HasPrefix(line, "overlay_bridge_") {
			continue
		}
		name, rest, _ := strings.Cut(line, " ")
		if i := strings.IndexByte(line, '}'); i >= 0 {
			name, rest = line[:i+1], line[i+1:]
		}
		f := strings.Fields(rest)
		if len(f) == 0 {
			continue
		}
		v, err := strconv.ParseFloat(f[0], 64)
		if err != nil {
			continue
		}
		switch {
		case strings.HasPrefix(name, "overlay_bridge_feed_total{") && strings.Contains(name, `outcome="shed"`):
			l.Shed, l.HasShed = v, true
		case name == "overlay_bridge_engine_queue_depth":
			l.Depth, l.HasQueue = v, true
		case name == "overlay_bridge_engine_queue_capacity":
			l.Capacity = v
		case name == "overlay_bridge_engine_queue_bytes":
			l.Bytes = v
		case name == "overlay_bridge_engine_queue_bytes_capacity":
			l.BytesCap = v
		}
	}
	return l
}

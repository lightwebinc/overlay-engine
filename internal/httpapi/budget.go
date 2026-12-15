package httpapi

import (
	"math"
	"net/netip"
	"sync"
	"time"
)

// SubmitBudgetConfig configures a SubmitBudget.
type SubmitBudgetConfig struct {
	// PerSec is the requests a second one client may make; BytesPerSec the
	// body bytes a second. 0 turns that budget off.
	PerSec, BytesPerSec uint64
	// MaxClients bounds the clients tracked at once; 0 is
	// DefaultSubmitClients.
	MaxClients int
}

// DefaultSubmitClients is the most clients a SubmitBudget tracks at once.
const DefaultSubmitClients = 65536

// The budget label values of overlay_go_submit_limited_total.
const (
	BudgetRequests = "requests"
	BudgetBytes    = "bytes"
	BudgetClients  = "clients"
)

// SubmitBudget is each remote client's budget on POST /submit: a token
// bucket of requests and one of body bytes, both refilled at the configured
// rate and holding a burst of twice it (the byte bucket at least MaxBody,
// so the largest body is always possible).
//
// A client is the caller's address: an IPv4 address, or an IPv6 /64 (one
// subscriber holds a whole /64). The host has no trusted proxy setting, so
// a forwarding header is never read: behind a reverse proxy every caller is
// the proxy. Loopback callers are never budgeted: they are the host's own
// bridge and applications.
//
// The clients tracked are bounded. A client whose buckets have refilled is
// forgotten (it is then the same as a new one, so nothing is lost); with
// MaxClients still in use a new client is refused until one is.
type SubmitBudget struct {
	reqRate, reqBurst   float64
	byteRate, byteBurst float64
	max                 int
	now                 func() time.Time

	mu      sync.Mutex
	clients map[netip.Addr]*submitClient
	swept   time.Time
}

type submitClient struct {
	reqs, bytes float64
	at          time.Time
}

// NewSubmitBudget builds a budget; nil (no budget) when both rates are 0.
func NewSubmitBudget(c SubmitBudgetConfig) *SubmitBudget {
	if c.PerSec == 0 && c.BytesPerSec == 0 {
		return nil
	}
	if c.MaxClients <= 0 {
		c.MaxClients = DefaultSubmitClients
	}
	b := &SubmitBudget{
		reqRate: float64(c.PerSec), reqBurst: 2 * float64(c.PerSec),
		byteRate: float64(c.BytesPerSec), byteBurst: 2 * float64(c.BytesPerSec),
		max: c.MaxClients, now: time.Now, clients: map[netip.Addr]*submitClient{},
	}
	if b.byteRate > 0 {
		b.byteBurst = math.Max(b.byteBurst, MaxBody)
	}
	return b
}

// clientOf is the budget key of a request's RemoteAddr and whether it is
// budgeted at all. An address that does not parse shares one key.
func clientOf(remoteAddr string) (netip.Addr, bool) {
	ap, err := netip.ParseAddrPort(remoteAddr)
	if err != nil {
		return netip.Addr{}, true
	}
	a := ap.Addr().Unmap().WithZone("")
	if a.IsLoopback() {
		return a, false
	}
	if a.Is6() {
		p, _ := a.Prefix(64)
		a = p.Addr()
	}
	return a, true
}

// refill brings a client's buckets up to now.
func (b *SubmitBudget) refill(c *submitClient, now time.Time) {
	if dt := now.Sub(c.at).Seconds(); dt > 0 {
		c.reqs = math.Min(b.reqBurst, c.reqs+dt*b.reqRate)
		c.bytes = math.Min(b.byteBurst, c.bytes+dt*b.byteRate)
		c.at = now
	}
}

// sweep forgets every client whose buckets are full again.
func (b *SubmitBudget) sweep(now time.Time) {
	for k, c := range b.clients {
		b.refill(c, now)
		if c.reqs >= b.reqBurst && c.bytes >= b.byteBurst {
			delete(b.clients, k)
		}
	}
	b.swept = now
}

// Take charges one request with a body of contentLength bytes (below zero:
// not declared; Charge is then called with what was read) to the caller's
// budget. It answers "" when the request may go on; else the budget that
// refused it (BudgetRequests, BudgetBytes, BudgetClients) and how long
// until it would pass, and charges nothing. A nil budget refuses nothing.
func (b *SubmitBudget) Take(remoteAddr string, contentLength int64) (string, time.Duration) {
	if b == nil {
		return "", 0
	}
	key, budgeted := clientOf(remoteAddr)
	if !budgeted {
		return "", 0
	}
	now := b.now()
	b.mu.Lock()
	defer b.mu.Unlock()
	// Idle clients go once a second at most, so the map follows the clients
	// in use and a full map costs one pass, not one a request.
	if now.Sub(b.swept) >= time.Second {
		b.sweep(now)
	}
	c := b.clients[key]
	if c == nil {
		if len(b.clients) >= b.max {
			return BudgetClients, time.Second
		}
		c = &submitClient{reqs: b.reqBurst, bytes: b.byteBurst, at: now}
		b.clients[key] = c
	}
	b.refill(c, now)
	if b.reqRate > 0 && c.reqs < 1 {
		return BudgetRequests, seconds((1 - c.reqs) / b.reqRate)
	}
	if b.byteRate > 0 {
		// An undeclared length needs a balance above zero: it is charged
		// after the read, and may overdraw once by one body at most.
		need := math.Max(1, float64(contentLength))
		if c.bytes < need {
			return BudgetBytes, seconds((need - c.bytes) / b.byteRate)
		}
	}
	if b.reqRate > 0 {
		c.reqs--
	}
	if b.byteRate > 0 && contentLength > 0 {
		c.bytes -= float64(contentLength)
	}
	return "", 0
}

// Charge takes n body bytes from the caller's budget after the fact, for a
// body whose length was not declared. The balance may go below zero.
func (b *SubmitBudget) Charge(remoteAddr string, n int64) {
	if b == nil || b.byteRate == 0 || n <= 0 {
		return
	}
	key, budgeted := clientOf(remoteAddr)
	if !budgeted {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	c := b.clients[key]
	if c == nil {
		// Forgotten while its body was read (its buckets were full).
		if len(b.clients) >= b.max {
			return
		}
		c = &submitClient{reqs: b.reqBurst, bytes: b.byteBurst, at: b.now()}
		b.clients[key] = c
	}
	c.bytes -= float64(n)
}

// Clients is how many clients are tracked now.
func (b *SubmitBudget) Clients() int {
	if b == nil {
		return 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.clients)
}

func seconds(s float64) time.Duration { return time.Duration(s * float64(time.Second)) }

// retrySeconds is a wait as a Retry-After value: whole seconds, rounded up,
// at least 1.
func retrySeconds(d time.Duration) int {
	return max(1, int(math.Ceil(d.Seconds())))
}

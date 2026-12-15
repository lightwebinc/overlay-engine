package httpapi

import (
	"container/list"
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
// The clients tracked are bounded, and a full map never refuses anyone:
//   - once a second, every client whose buckets have refilled is forgotten
//     (it is then the same as a new one, so nothing is lost);
//   - a new client arriving at a full map takes the place of one of the
//     least recently seen, a refilled one if there is one among them;
//   - with the map filling (four fifths for IPv6, nine tenths for IPv4) a
//     client not yet tracked is tracked by its range instead (an IPv6 /48,
//     an IPv4 /24), so a range spraying source addresses shares one budget
//     and cannot push out the clients in use, which keep their own.
type SubmitBudget struct {
	reqRate, reqBurst   float64
	byteRate, byteBurst float64
	max                 int
	now                 func() time.Time

	mu      sync.Mutex
	clients map[netip.Prefix]*list.Element // of *submitClient
	seen    *list.List                     // most recently seen first
	swept   time.Time
}

type submitClient struct {
	key         netip.Prefix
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
		max: c.MaxClients, now: time.Now, clients: map[netip.Prefix]*list.Element{}, seen: list.New(),
	}
	if b.byteRate > 0 {
		b.byteBurst = math.Max(b.byteBurst, MaxBody)
	}
	return b
}

// clientOf is a request's RemoteAddr as budget keys: the client's own (an
// IPv4 address, an IPv6 /64) and its range's (an IPv4 /24, an IPv6 /48),
// and whether it is budgeted at all. An address that does not parse shares
// one key.
func clientOf(remoteAddr string) (own, wide netip.Prefix, budgeted bool) {
	ap, err := netip.ParseAddrPort(remoteAddr)
	if err != nil {
		return netip.Prefix{}, netip.Prefix{}, true
	}
	a := ap.Addr().Unmap().WithZone("")
	if a.IsLoopback() {
		return own, wide, false
	}
	if a.Is6() {
		own, _ = a.Prefix(64)
		wide, _ = a.Prefix(48)
	} else {
		own, _ = a.Prefix(32)
		wide, _ = a.Prefix(24)
	}
	return own, wide, true
}

// refill brings a client's buckets up to now.
func (b *SubmitBudget) refill(c *submitClient, now time.Time) {
	if dt := now.Sub(c.at).Seconds(); dt > 0 {
		c.reqs = math.Min(b.reqBurst, c.reqs+dt*b.reqRate)
		c.bytes = math.Min(b.byteBurst, c.bytes+dt*b.byteRate)
		c.at = now
	}
}

func (b *SubmitBudget) full(c *submitClient) bool {
	return c.reqs >= b.reqBurst && c.bytes >= b.byteBurst
}

func (b *SubmitBudget) forget(e *list.Element) {
	delete(b.clients, e.Value.(*submitClient).key)
	b.seen.Remove(e)
}

// sweep forgets every client whose buckets are full again.
func (b *SubmitBudget) sweep(now time.Time) {
	for e := b.seen.Front(); e != nil; {
		next := e.Next()
		c := e.Value.(*submitClient)
		b.refill(c, now)
		if b.full(c) {
			b.forget(e)
		}
		e = next
	}
	b.swept = now
}

// evictScan is how many of the least recently seen clients evict looks at
// for a refilled one.
const evictScan = 16

// evict makes room for one client: of the least recently seen, a refilled
// one (forgetting it loses nothing), else the least recently seen of all.
func (b *SubmitBudget) evict(now time.Time) {
	e := b.seen.Back()
	for i := 0; e != nil && i < evictScan; i, e = i+1, e.Prev() {
		c := e.Value.(*submitClient)
		b.refill(c, now)
		if b.full(c) {
			b.forget(e)
			return
		}
	}
	if e = b.seen.Back(); e != nil {
		b.forget(e)
	}
}

// client is the caller's tracked state, created (full) when new. A client
// already tracked by its own key keeps it; a new one is tracked by its
// range once the map is filling, and for as long as the range's record is
// kept: were it given a record of its own as soon as the map had room
// again, a range would get a fresh burst each time the map's fill crossed
// the mark.
func (b *SubmitBudget) client(own, wide netip.Prefix, now time.Time) *submitClient {
	for _, k := range []netip.Prefix{own, wide} {
		if e := b.clients[k]; e != nil {
			b.seen.MoveToFront(e)
			return e.Value.(*submitClient)
		}
	}
	key := own
	fill := b.max * 8 / 10
	if own.Addr().Is4() {
		fill = b.max * 9 / 10
	}
	if len(b.clients) >= fill {
		key = wide
	}
	if len(b.clients) >= b.max {
		b.evict(now)
	}
	c := &submitClient{key: key, reqs: b.reqBurst, bytes: b.byteBurst, at: now}
	b.clients[key] = b.seen.PushFront(c)
	return c
}

// Reserved is the MaxBody a request of undeclared length holds of its
// client's byte budget while its body is read. Call Used with what was read.
type Reserved struct {
	b *SubmitBudget
	c *submitClient
}

// Used gives back what the request reserved and did not read. A nil
// Reserved (a declared length, no byte budget) does nothing.
func (r *Reserved) Used(n int64) {
	if r == nil {
		return
	}
	r.b.mu.Lock()
	defer r.b.mu.Unlock()
	// A client forgotten meanwhile had refilled: the refund is then to a
	// record nothing reads, and nothing is owed.
	r.c.bytes = math.Min(r.b.byteBurst, r.c.bytes+float64(MaxBody-min(max(n, 0), MaxBody)))
}

// Take charges one request with a body of contentLength bytes to the
// caller's budget. It answers "" when the request may go on; else the
// budget that refused it (BudgetRequests, BudgetBytes) and how long until
// it would pass, and charges nothing. A nil budget refuses nothing.
//
// A body of undeclared length (contentLength below zero) is charged the
// largest body there is, MaxBody, before it is read, so requests in flight
// can never hold more unread bytes than the client's budget; the caller
// gives back the rest through the Reserved once the body is read. The byte
// burst is at least MaxBody, so one such upload at a time always passes.
// One that cannot reserve is told to wait a second, whatever is short.
func (b *SubmitBudget) Take(remoteAddr string, contentLength int64) (*Reserved, string, time.Duration) {
	if b == nil {
		return nil, "", 0
	}
	own, wide, budgeted := clientOf(remoteAddr)
	if !budgeted {
		return nil, "", 0
	}
	now := b.now()
	b.mu.Lock()
	defer b.mu.Unlock()
	// Idle clients go once a second, so the map follows the clients in use.
	if now.Sub(b.swept) >= time.Second {
		b.sweep(now)
	}
	c := b.client(own, wide, now)
	b.refill(c, now)
	if b.reqRate > 0 && c.reqs < 1 {
		return nil, BudgetRequests, seconds((1 - c.reqs) / b.reqRate)
	}
	need := float64(max(contentLength, 0))
	if contentLength < 0 {
		need = MaxBody
	}
	if b.byteRate > 0 && c.bytes < need {
		if contentLength < 0 {
			// The largest body could not be reserved. What is short is
			// mostly held by the client's uploads in flight, which give
			// back what they do not use when they end, so the time to
			// refill it all is far too long an answer: ask again shortly.
			return nil, BudgetBytes, time.Second
		}
		return nil, BudgetBytes, seconds((need - c.bytes) / b.byteRate)
	}
	if b.reqRate > 0 {
		c.reqs--
	}
	if b.byteRate == 0 {
		return nil, "", 0
	}
	c.bytes -= need
	if contentLength < 0 {
		return &Reserved{b: b, c: c}, "", 0
	}
	return nil, "", 0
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

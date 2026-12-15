package httpapi

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/overlay"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/lightwebinc/overlay-engine/internal/metrics"
	"github.com/lightwebinc/overlay-engine/internal/safe"
)

// clock is a budget's time, moved by hand.
type clock struct{ t time.Time }

func (c *clock) now() time.Time { return c.t }

func budget(c SubmitBudgetConfig) (*SubmitBudget, *clock) {
	ck := &clock{t: time.Unix(1_700_000_000, 0)}
	b := NewSubmitBudget(c)
	b.now = ck.now
	return b, ck
}

func TestSubmitBudgetOff(t *testing.T) {
	if b := NewSubmitBudget(SubmitBudgetConfig{}); b != nil {
		t.Fatal("0 and 0 is no budget")
	}
	var b *SubmitBudget
	if which, _ := b.Take("192.0.2.1:5", 1<<40); which != "" {
		t.Fatalf("a nil budget refused: %s", which)
	}
	b.Charge("192.0.2.1:5", 10)
}

// The request budget refuses past the burst, per client, and recovers at
// the rate.
func TestSubmitBudgetRequests(t *testing.T) {
	b, ck := budget(SubmitBudgetConfig{PerSec: 5}) // burst 10
	for i := range 10 {
		if which, _ := b.Take("192.0.2.1:1000", 100); which != "" {
			t.Fatalf("request %d refused: %s", i, which)
		}
	}
	which, wait := b.Take("192.0.2.1:2000", 100) // the port is not the client
	if which != BudgetRequests || wait <= 0 || wait > 200*time.Millisecond {
		t.Fatalf("over the burst: %q, wait %v", which, wait)
	}
	// Another client has its own budget; loopback has none.
	if which, _ := b.Take("192.0.2.2:1000", 100); which != "" {
		t.Fatalf("another client refused: %s", which)
	}
	for range 100 {
		if which, _ := b.Take("127.0.0.1:1000", 100); which != "" {
			t.Fatalf("loopback refused: %s", which)
		}
		if which, _ := b.Take("[::1]:1000", 100); which != "" {
			t.Fatalf("loopback refused: %s", which)
		}
	}
	ck.t = ck.t.Add(wait)
	if which, _ := b.Take("192.0.2.1:1000", 100); which != "" {
		t.Fatalf("refused after the wait it was told: %s", which)
	}
	if which, _ := b.Take("192.0.2.1:1000", 100); which != BudgetRequests {
		t.Fatalf("a second request at once passed: %q", which)
	}
}

// The byte budget refuses a declared length it cannot cover, charges
// nothing for the refusal, and recovers.
func TestSubmitBudgetBytes(t *testing.T) {
	const rate = 64 << 20
	b, ck := budget(SubmitBudgetConfig{BytesPerSec: rate}) // burst 128 MiB
	if which, _ := b.Take("192.0.2.1:1", MaxBody); which != "" {
		t.Fatal(which)
	}
	if which, _ := b.Take("192.0.2.1:1", MaxBody); which != "" {
		t.Fatal(which)
	}
	which, wait := b.Take("192.0.2.1:1", 32<<20)
	if which != BudgetBytes || wait != 500*time.Millisecond {
		t.Fatalf("empty bucket: %q, wait %v", which, wait)
	}
	ck.t = ck.t.Add(wait)
	if which, _ := b.Take("192.0.2.1:1", 32<<20); which != "" {
		t.Fatalf("refused after the wait it was told: %s", which)
	}
	// An undeclared length is charged after the read and may overdraw once.
	ck.t = ck.t.Add(time.Second)
	if which, _ := b.Take("192.0.2.1:1", -1); which != "" {
		t.Fatal(which)
	}
	b.Charge("192.0.2.1:1", MaxBody) // all of the 64 MiB refilled
	if which, _ := b.Take("192.0.2.1:1", -1); which != BudgetBytes {
		t.Fatalf("a client with nothing left passed: %q", which)
	}
	ck.t = ck.t.Add(time.Millisecond)
	if which, _ := b.Take("192.0.2.1:1", -1); which != "" {
		t.Fatalf("refused with a balance again: %s", which)
	}
	b.Charge("192.0.2.1:1", MaxBody) // overdrawn by nearly a whole body
	ck.t = ck.t.Add(500 * time.Millisecond)
	if which, _ := b.Take("192.0.2.1:1", -1); which != BudgetBytes {
		t.Fatalf("an overdrawn client passed: %q", which)
	}
}

// A byte rate below the largest body still lets one largest body through.
func TestSubmitBudgetSmallByteRate(t *testing.T) {
	b, _ := budget(SubmitBudgetConfig{BytesPerSec: 1024})
	if which, _ := b.Take("192.0.2.1:1", MaxBody); which != "" {
		t.Fatalf("the largest body refused: %s", which)
	}
	if which, wait := b.Take("192.0.2.1:1", 2048); which != BudgetBytes || wait != 2*time.Second {
		t.Fatalf("%q %v", which, wait)
	}
}

// One IPv6 /64 is one client.
func TestSubmitBudgetIPv6Prefix(t *testing.T) {
	b, _ := budget(SubmitBudgetConfig{PerSec: 1}) // burst 2
	for _, a := range []string{"[2001:db8:1:2::1]:1", "[2001:db8:1:2:ffff::9]:1"} {
		if which, _ := b.Take(a, 1); which != "" {
			t.Fatal(which)
		}
	}
	if which, _ := b.Take("[2001:db8:1:2:aaaa::1]:1", 1); which != BudgetRequests {
		t.Fatalf("a third address of the /64 passed: %q", which)
	}
	if which, _ := b.Take("[2001:db8:1:3::1]:1", 1); which != "" {
		t.Fatalf("another /64 refused: %s", which)
	}
	if b.Clients() != 2 {
		t.Fatalf("clients = %d", b.Clients())
	}
}

// The clients tracked are bounded, and idle ones are forgotten.
func TestSubmitBudgetEviction(t *testing.T) {
	b, ck := budget(SubmitBudgetConfig{PerSec: 10, MaxClients: 100}) // refilled after 0.1 s idle
	for i := range 100 {
		if which, _ := b.Take(fmt.Sprintf("198.51.100.%d:1", i), 1); which != "" {
			t.Fatalf("client %d refused: %s", i, which)
		}
	}
	if which, wait := b.Take("203.0.113.1:1", 1); which != BudgetClients || wait <= 0 {
		t.Fatalf("client 101 with the map full: %q", which)
	}
	if b.Clients() != 100 {
		t.Fatalf("clients = %d, the bound is 100", b.Clients())
	}
	// A tracked client is still served while the map is full.
	if which, _ := b.Take("198.51.100.7:1", 1); which != "" {
		t.Fatalf("a tracked client refused: %s", which)
	}
	// Everyone idle for a second: all forgotten, the newcomer served.
	ck.t = ck.t.Add(time.Second)
	if which, _ := b.Take("203.0.113.1:1", 1); which != "" {
		t.Fatalf("refused after the idle clients left: %s", which)
	}
	if b.Clients() != 1 {
		t.Fatalf("clients = %d after eviction, want 1", b.Clients())
	}
}

// budgetServer serves the routes with every caller seen as remote.
func budgetServer(b *SubmitBudget, s Submitter) (*httptest.Server, *metrics.Metrics) {
	m := metrics.New([]string{"tm_a"})
	h := Handler(Deps{Submit: s, Lookup: fakeLookup{}, Topics: []string{"tm_a"}, Ready: func() bool { return true },
		Metrics: m, Log: slog.New(slog.NewTextHandler(io.Discard, nil)), Budget: b})
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.RemoteAddr = "192.0.2.50:4000"
		h.ServeHTTP(w, r)
	})), m
}

// Over budget, /submit answers 429 with Retry-After and counts it; the
// submitter is never reached; after the wait the client is served again.
func TestSubmitOverBudget(t *testing.T) {
	b, ck := budget(SubmitBudgetConfig{PerSec: 1}) // burst 2
	sub := &fakeSubmit{}
	srv, m := budgetServer(b, sub)
	defer srv.Close()
	hdr := map[string]string{"X-Topics": "tm_a"}
	for range 2 {
		if code, body, _ := post(t, srv.URL+"/submit", hdr, []byte("beef")); code != 200 {
			t.Fatalf("%d %s", code, body)
		}
	}
	sub.body = nil
	code, body, h := post(t, srv.URL+"/submit", hdr, []byte("beef"))
	if code != http.StatusTooManyRequests || h.Get("Retry-After") != "1" {
		t.Fatalf("%d %s Retry-After=%q", code, body, h.Get("Retry-After"))
	}
	if sub.body != nil {
		t.Fatal("a refused request reached the pipeline")
	}
	if got := testutil.ToFloat64(m.SubmitLimited.WithLabelValues(BudgetRequests)); got != 1 {
		t.Fatalf("counted %v", got)
	}
	ck.t = ck.t.Add(time.Second)
	if code, body, _ := post(t, srv.URL+"/submit", hdr, []byte("beef")); code != 200 {
		t.Fatalf("after Retry-After: %d %s", code, body)
	}
}

// A body the remaining byte budget cannot cover is refused by its
// Content-Length, before it is read.
func TestSubmitOverByteBudgetUnread(t *testing.T) {
	b, _ := budget(SubmitBudgetConfig{BytesPerSec: 1024}) // burst MaxBody
	srv, m := budgetServer(b, &fakeSubmit{})
	defer srv.Close()
	hdr := map[string]string{"X-Topics": "tm_a"}
	if code, body, _ := post(t, srv.URL+"/submit", hdr, make([]byte, MaxBody-10)); code != 200 {
		t.Fatalf("%d %s", code, body)
	}
	// 10 bytes left. The request says 1 MiB and sends none of it: an answer
	// at all means the host did not wait for the body.
	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/submit", &never{})
	req.ContentLength = 1 << 20
	req.Header.Set("X-Topics", "tm_a")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	secs, _ := strconv.Atoi(resp.Header.Get("Retry-After"))
	if resp.StatusCode != http.StatusTooManyRequests || secs != 1024 {
		t.Fatalf("%d Retry-After=%q", resp.StatusCode, resp.Header.Get("Retry-After"))
	}
	if got := testutil.ToFloat64(m.SubmitLimited.WithLabelValues(BudgetBytes)); got != 1 {
		t.Fatalf("counted %v", got)
	}
}

// never is a request body that is never sent.
type never struct{ bytes.Buffer }

func (*never) Read([]byte) (int, error) { select {} }

// A declared length over the ceiling answers 413 without the body.
func TestSubmitTooLargeDeclared(t *testing.T) {
	srv, _ := server(&fakeSubmit{}, fakeLookup{})
	defer srv.Close()
	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/submit", &never{})
	req.ContentLength = MaxBody + 1
	req.Header.Set("X-Topics", "tm_a")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("%d", resp.StatusCode)
	}
}

type panicSubmit struct{}

func (panicSubmit) Submit(context.Context, []byte, []string) (overlay.Steak, error) {
	panic("boom")
}

// A route that panics answers 500, is counted, and the server serves the
// next request.
func TestRoutePanicAnswers500(t *testing.T) {
	m := metrics.New([]string{"tm_a"})
	g := &safe.Guard{Log: slog.New(slog.NewTextHandler(io.Discard, nil)), Panics: m.Panics}
	srv := httptest.NewServer(Handler(Deps{Submit: panicSubmit{}, Lookup: fakeLookup{}, Topics: []string{"tm_a"},
		Ready: func() bool { return true }, Metrics: m, Log: g.Log, Guard: g}))
	defer srv.Close()
	code, body, _ := post(t, srv.URL+"/submit", map[string]string{"X-Topics": "tm_a"}, []byte("beef"))
	if code != http.StatusInternalServerError || body != `{"error":"internal error"}` {
		t.Fatalf("%d %s", code, body)
	}
	if got := testutil.ToFloat64(m.Panics.WithLabelValues(safe.Host, "http")); got != 1 {
		t.Fatalf("counted %v", got)
	}
	resp, err := http.Get(srv.URL + "/healthz")
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("after the panic: %v %v", resp, err)
	}
	_ = resp.Body.Close()
}

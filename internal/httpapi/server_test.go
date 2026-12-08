package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/bsv-blockchain/go-sdk/overlay"
	"github.com/bsv-blockchain/go-sdk/overlay/lookup"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/lightwebinc/overlay-bridge/pkg/spv"

	"github.com/lightwebinc/overlay-engine/internal/bridgetrust"
	"github.com/lightwebinc/overlay-engine/internal/metrics"
	"github.com/lightwebinc/overlay-engine/internal/pipeline"
)

func TestParseTopics(t *testing.T) {
	ok := map[string]string{
		`tm_a`:               "tm_a",
		` tm_a , tm_b `:      "tm_a,tm_b",
		`["tm_a","tm_b"]`:    "tm_a,tm_b",
		`[" tm_a ", "tm_a"]`: "tm_a",
		`tm_a,tm_b,tm_a`:     "tm_a,tm_b",
	}
	for in, want := range ok {
		got, err := ParseTopics([]string{in})
		if err != nil || strings.Join(got, ",") != want {
			t.Errorf("%q: %v %v, want %s", in, got, err, want)
		}
	}
	for _, bad := range [][]string{nil, {""}, {"tm_a,"}, {`["tm_a",""]`}, {`[`}, {"[]"}, {"tm_a", "tm_b"}} {
		if got, err := ParseTopics(bad); err == nil {
			t.Errorf("%q accepted as %v", bad, got)
		}
	}
}

type fakeSubmit struct {
	steak  overlay.Steak
	err    error
	topics []string
	body   []byte
}

func (f *fakeSubmit) Submit(_ context.Context, raw []byte, topics []string) (overlay.Steak, error) {
	f.topics, f.body = topics, raw
	return f.steak, f.err
}

type fakeLookup struct{ ans *lookup.LookupAnswer }

func (f fakeLookup) Lookup(context.Context, *lookup.LookupQuestion) (*lookup.LookupAnswer, error) {
	if f.ans == nil {
		return nil, errors.New("boom")
	}
	return f.ans, nil
}

func server(s Submitter, l Looker) (*httptest.Server, *metrics.Metrics) {
	m := metrics.New([]string{"tm_a"})
	return httptest.NewServer(Handler(Deps{Submit: s, Lookup: l, Topics: []string{"tm_a"}, Ready: func() bool { return true },
		Metrics: m, Log: slog.New(slog.NewTextHandler(io.Discard, nil))})), m
}

func post(t *testing.T, url string, hdr map[string]string, body []byte) (int, string, http.Header) {
	t.Helper()
	req, _ := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b), resp.Header
}

func TestSubmitShapes(t *testing.T) {
	fs := &fakeSubmit{steak: overlay.Steak{"tm_a": {OutputsToAdmit: []uint32{0, 1}}}}
	srv, m := server(fs, fakeLookup{})
	defer srv.Close()

	code, body, _ := post(t, srv.URL+"/submit", map[string]string{"X-Topics": `["tm_a"]`}, []byte{1, 2, 3})
	if code != 200 || body != `{"tm_a":{"outputsToAdmit":[0,1],"coinsToRetain":[]}}` {
		t.Fatalf("%d %s", code, body)
	}
	if !bytes.Equal(fs.body, []byte{1, 2, 3}) {
		t.Fatal("body not passed verbatim")
	}
	for _, c := range []struct {
		hdr  string
		body []byte
		code int
	}{
		{"", []byte{1}, 400},
		{"tm_b", []byte{1}, 400},
		{"tm_a", nil, 400},
	} {
		h := map[string]string{}
		if c.hdr != "" {
			h["X-Topics"] = c.hdr
		}
		if code, body, _ := post(t, srv.URL+"/submit", h, c.body); code != c.code {
			t.Errorf("%q: %d %s", c.hdr, code, body)
		}
	}
	if got := testutil.ToFloat64(m.Submits.WithLabelValues(metrics.ResultMalformed)); got != 3 {
		t.Fatalf("malformed counted %v", got)
	}
}

func TestSubmitTooLarge(t *testing.T) {
	srv, _ := server(&fakeSubmit{}, fakeLookup{})
	defer srv.Close()
	code, _, _ := post(t, srv.URL+"/submit", map[string]string{"X-Topics": "tm_a"}, make([]byte, MaxBody+1))
	if code != http.StatusRequestEntityTooLarge {
		t.Fatalf("%d", code)
	}
}

func TestSubmitStatusByKind(t *testing.T) {
	for kind, want := range map[pipeline.Kind]int{
		pipeline.KindRefused: 400, pipeline.KindMalformed: 400,
		pipeline.KindUnavailable: 503, pipeline.KindPending: 503, pipeline.KindError: 500,
	} {
		srv, _ := server(&fakeSubmit{err: &pipeline.Error{Kind: kind, Err: errors.New("x")}}, fakeLookup{})
		code, _, hdr := post(t, srv.URL+"/submit", map[string]string{"X-Topics": "tm_a"}, []byte{1})
		srv.Close()
		if code != want {
			t.Errorf("%s: %d, want %d", kind, code, want)
		}
		if want == 503 && hdr.Get("Retry-After") == "" {
			t.Errorf("%s: no Retry-After", kind)
		}
	}
}

func TestLookupShape(t *testing.T) {
	ans := &lookup.LookupAnswer{Type: lookup.AnswerTypeOutputList, Outputs: []*lookup.OutputListItem{{Beef: []byte{1, 255}, OutputIndex: 3}}}
	srv, _ := server(&fakeSubmit{}, fakeLookup{ans: ans})
	defer srv.Close()
	code, body, _ := post(t, srv.URL+"/lookup", nil, []byte(`{"service":"ls_anytx","query":{"all":true}}`))
	if code != 200 || body != `{"type":"output-list","outputs":[{"beef":[1,255],"outputIndex":3}]}` {
		t.Fatalf("%d %s", code, body)
	}
	var v map[string]any
	if err := json.Unmarshal([]byte(body), &v); err != nil {
		t.Fatal(err)
	}
	if code, _, _ := post(t, srv.URL+"/lookup", nil, []byte(`{"query":{}}`)); code != 400 {
		t.Fatalf("no service: %d", code)
	}
	if code, _, _ := post(t, srv.URL+"/lookup", nil, make([]byte, MaxQuestion+1)); code != 413 {
		t.Fatalf("big: %d", code)
	}
}

func TestLookupError(t *testing.T) {
	srv, _ := server(&fakeSubmit{}, fakeLookup{})
	defer srv.Close()
	if code, _, _ := post(t, srv.URL+"/lookup", nil, []byte(`{"service":"ls_x","query":{}}`)); code != 400 {
		t.Fatalf("%d", code)
	}
}

// verifiedSubmit records which path a submission took.
type verifiedSubmit struct {
	fakeSubmit
	verified, full int
}

func (v *verifiedSubmit) Submit(ctx context.Context, raw []byte, topics []string) (overlay.Steak, error) {
	v.full++
	return v.fakeSubmit.Submit(ctx, raw, topics)
}

func (v *verifiedSubmit) SubmitBridgeVerified(ctx context.Context, raw []byte, topics []string) (overlay.Steak, error) {
	v.verified++
	return v.fakeSubmit.Submit(ctx, raw, topics)
}

// TestSubmitBridgeMarker: only an accepted marker takes the bridge-verified
// path; a marker from off the machine, over other bytes, sent twice or to a
// host with trust off takes the full one, and each is counted.
func TestSubmitBridgeMarker(t *testing.T) {
	key := bytes.Repeat([]byte{9}, 32)
	body := []byte{1, 0, 0xbe, 0xef}
	vs := &verifiedSubmit{fakeSubmit: fakeSubmit{steak: overlay.Steak{"tm_a": {}}}}
	m := metrics.New([]string{"tm_a"})
	h := Handler(Deps{Submit: vs, Lookup: fakeLookup{}, Topics: []string{"tm_a"}, Ready: func() bool { return true },
		Metrics: m, Log: slog.New(slog.NewTextHandler(io.Discard, nil)), Trust: bridgetrust.New(key)})
	send := func(remote string, body []byte, markers ...string) int {
		req := httptest.NewRequest(http.MethodPost, "/submit", bytes.NewReader(body))
		req.RemoteAddr = remote
		req.Header.Set("x-topics", "tm_a")
		for _, mk := range markers {
			req.Header.Add(bridgetrust.Header, mk)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		return w.Code
	}
	good := spv.Marker(key, body)
	for _, c := range []struct {
		name     string
		remote   string
		markers  []string
		verified bool
		result   string
	}{
		{"accepted", "127.0.0.1:1", []string{good}, true, "accepted"},
		{"v6 loopback", "[::1]:1", []string{good}, true, "accepted"},
		{"off the machine", "192.0.2.10:1", []string{good}, false, "not_loopback"},
		{"other bytes", "127.0.0.1:1", []string{spv.Marker(key, []byte{1, 0})}, false, "bad_mac"},
		{"twice", "127.0.0.1:1", []string{good, good}, false, "bad_mac"},
		{"no marker", "127.0.0.1:1", nil, false, ""},
	} {
		v0, f0 := vs.verified, vs.full
		var before float64
		if c.result != "" {
			before = testutil.ToFloat64(m.BridgeMarker.WithLabelValues(c.result))
		}
		if code := send(c.remote, body, c.markers...); code != 200 {
			t.Fatalf("%s: %d", c.name, code)
		}
		if got := vs.verified - v0; got != map[bool]int{true: 1, false: 0}[c.verified] || vs.full-f0 != map[bool]int{true: 0, false: 1}[c.verified] {
			t.Fatalf("%s: verified %d full %d", c.name, vs.verified-v0, vs.full-f0)
		}
		if c.result != "" {
			if got := testutil.ToFloat64(m.BridgeMarker.WithLabelValues(c.result)) - before; got != 1 {
				t.Fatalf("%s: %s counted %v", c.name, c.result, got)
			}
		}
	}

	// Trust off: counted as disabled, verified in full.
	vs2 := &verifiedSubmit{fakeSubmit: fakeSubmit{steak: overlay.Steak{"tm_a": {}}}}
	m2 := metrics.New([]string{"tm_a"})
	h = Handler(Deps{Submit: vs2, Lookup: fakeLookup{}, Topics: []string{"tm_a"}, Ready: func() bool { return true },
		Metrics: m2, Log: slog.New(slog.NewTextHandler(io.Discard, nil))})
	req := httptest.NewRequest(http.MethodPost, "/submit", bytes.NewReader(body))
	req.RemoteAddr = "127.0.0.1:1"
	req.Header.Set("x-topics", "tm_a")
	req.Header.Set(bridgetrust.Header, good)
	h.ServeHTTP(httptest.NewRecorder(), req)
	if vs2.full != 1 || vs2.verified != 0 || testutil.ToFloat64(m2.BridgeMarker.WithLabelValues("disabled")) != 1 {
		t.Fatalf("trust off: full %d verified %d", vs2.full, vs2.verified)
	}

	// A submitter without the bridge-verified path verifies in full even
	// when the marker is accepted.
	plain := &fakeSubmit{steak: overlay.Steak{"tm_a": {}}}
	h = Handler(Deps{Submit: plain, Lookup: fakeLookup{}, Topics: []string{"tm_a"}, Ready: func() bool { return true },
		Metrics: metrics.New([]string{"tm_a"}), Log: slog.New(slog.NewTextHandler(io.Discard, nil)), Trust: bridgetrust.New(key)})
	req = httptest.NewRequest(http.MethodPost, "/submit", bytes.NewReader(body))
	req.RemoteAddr = "127.0.0.1:1"
	req.Header.Set("x-topics", "tm_a")
	req.Header.Set(bridgetrust.Header, good)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != 200 || !bytes.Equal(plain.body, body) {
		t.Fatalf("plain submitter: %d", w.Code)
	}
}

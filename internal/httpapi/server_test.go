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
	defer resp.Body.Close()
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

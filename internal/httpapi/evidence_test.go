package httpapi

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/bsv-blockchain/go-sdk/overlay"

	"github.com/lightwebinc/overlay-engine/internal/metrics"
)

// GET /hostEvidence answers 404 with no host stamp home, and the evidence
// as JSON with one.
func TestHostEvidence(t *testing.T) {
	type answer struct {
		Sheets []string          `json:"sheets"`
		Topics map[string]string `json:"topics"`
	}
	for name, c := range map[string]struct {
		f    func() (any, bool)
		code int
	}{
		"no func": {nil, http.StatusNotFound},
		"no home": {func() (any, bool) { return nil, false }, http.StatusNotFound},
		"evidence": {func() (any, bool) {
			return answer{Sheets: []string{"ab"}, Topics: map[string]string{"tm_a": "cd"}}, true
		}, http.StatusOK},
	} {
		srv := httptest.NewServer(Handler(Deps{Submit: &fakeSubmit{}, Lookup: fakeLookup{}, Topics: []string{"tm_a"},
			Ready: func() bool { return true }, Metrics: metrics.New([]string{"tm_a"}),
			Log:           slog.New(slog.NewTextHandler(io.Discard, nil)),
			TopicManagers: func() map[string]*overlay.MetaData { return nil }, HostEvidence: c.f}))
		resp, err := http.Get(srv.URL + "/hostEvidence")
		if err != nil {
			t.Fatal(err)
		}
		var a answer
		if resp.StatusCode == http.StatusOK {
			if err := json.NewDecoder(resp.Body).Decode(&a); err != nil {
				t.Fatal(err)
			}
		}
		_ = resp.Body.Close()
		srv.Close()
		if resp.StatusCode != c.code {
			t.Fatalf("%s: %d, want %d", name, resp.StatusCode, c.code)
		}
		if c.code == http.StatusOK && (len(a.Sheets) != 1 || a.Topics["tm_a"] != "cd") {
			t.Fatalf("%s: %+v", name, a)
		}
	}
}

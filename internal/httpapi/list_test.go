package httpapi

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/bsv-blockchain/go-sdk/overlay"

	"github.com/lightwebinc/overlay-engine/internal/metrics"
)

// GET /listTopicManagers answers what overlay-express answers, with an ETag
// that turns an unchanged list into a 304 and changes with the list.
func TestListTopicManagers(t *testing.T) {
	var mu sync.Mutex
	list := map[string]*overlay.MetaData{"tm_a": {Name: "A", Description: "a"}, "tm_b": nil}
	srv := httptest.NewServer(Handler(Deps{Submit: &fakeSubmit{}, Lookup: fakeLookup{}, Topics: []string{"tm_a"},
		Ready: func() bool { return true }, Metrics: metrics.New([]string{"tm_a"}),
		Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		TopicManagers: func() map[string]*overlay.MetaData {
			mu.Lock()
			defer mu.Unlock()
			out := map[string]*overlay.MetaData{}
			for k, v := range list {
				out[k] = v
			}
			return out
		}}))
	defer srv.Close()

	get := func(etag string) (int, map[string]map[string]string, string) {
		t.Helper()
		req, _ := http.NewRequest(http.MethodGet, srv.URL+"/listTopicManagers", nil)
		if etag != "" {
			req.Header.Set("If-None-Match", etag)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		var m map[string]map[string]string
		if resp.StatusCode == http.StatusOK {
			if err := json.NewDecoder(resp.Body).Decode(&m); err != nil {
				t.Fatal(err)
			}
		}
		return resp.StatusCode, m, resp.Header.Get("ETag")
	}
	code, m, tag := get("")
	if code != 200 || tag == "" || len(m) != 2 || m["tm_a"]["name"] != "A" || m["tm_a"]["shortDescription"] != "a" || m["tm_b"]["name"] != "tm_b" {
		t.Fatalf("%d %q %v", code, tag, m)
	}
	for _, v := range []string{tag, "W/" + tag, `"other", ` + tag} {
		if code, _, _ := get(v); code != http.StatusNotModified {
			t.Fatalf("same list, If-None-Match %s: %d, want 304", v, code)
		}
	}
	mu.Lock()
	list["tm_c"] = &overlay.MetaData{Name: "C"}
	mu.Unlock()
	code, m, tag2 := get(tag)
	if code != 200 || len(m) != 3 || tag2 == tag {
		t.Fatalf("changed list: %d %v %q", code, m, tag2)
	}
}

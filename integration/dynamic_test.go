package integration

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"

	"github.com/lightwebinc/overlay-engine/internal/config"
	"github.com/lightwebinc/overlay-engine/internal/host"
	"github.com/lightwebinc/overlay-engine/internal/hostrig"
	"github.com/lightwebinc/overlay-engine/internal/testutil"
)

// K3: a local application asks for a topic while it uses it. The ask is
// served after one reload, shared by the asks made together; the topic is
// listed and admitted; a lapsed or withdrawn ask takes it away again; and the
// asks survive a restart.
func TestDynamicTopics(t *testing.T) {
	host.CoalesceDynamic = 200 * time.Millisecond
	f := testutil.NewFixture(t, 0x41)
	hdr := testutil.NewHeaders(200, map[uint32]chainhash.Hash{testutil.SourceHeight: f.Root()})
	t.Cleanup(hdr.Close)
	dir := t.TempDir()
	for k, v := range map[string]string{
		"OVERLAY_STORE_INDEX": "pebble://" + filepath.Join(dir, "index"), "OVERLAY_STORE_BLOBS": "file://" + filepath.Join(dir, "blobs"),
		"OVERLAY_CHAIN_TRACKER_URL": hdr.URL, "OVERLAY_CHAIN_NETWORK": "all", "OVERLAY_GENESIS_HASH": config.GenesisTest,
		"OVERLAY_SPV_FINALITY": "ignore", "OVERLAY_TOPICS_DYNAMIC_FILE": filepath.Join(dir, "dynamic.json"),
		"OVERLAY_TOPICS_DYNAMIC_MAX": "3", "OVERLAY_TOPICS_DYNAMIC_MAX_TTL_SECONDS": "3600",
	} {
		t.Setenv(k, v)
	}
	envf := filepath.Join(dir, "host.env")
	if err := os.WriteFile(envf, []byte("OVERLAY_TOPICS=tm_a\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("OVERLAY_ENV_FILE", envf)

	start := func() (*host.Reloader, *rig, func()) {
		src, get, err := config.NewSource()
		if err != nil {
			t.Fatal(err)
		}
		pre, _ := config.LoadFrom(get)
		dyn, err := config.OpenDynamic(pre.DynamicFile, pre.Dynamic)
		if err != nil {
			t.Fatal(err)
		}
		get = dyn.Layer(get)
		cfg, err := config.LoadFrom(get)
		if err != nil {
			t.Fatal(err)
		}
		log := slog.New(slog.NewTextHandler(io.Discard, nil))
		h, err := host.NewFrom(t.Context(), cfg, get, "it", log)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		h.Start(ctx)
		rl := host.NewReloader(ctx, h, src, "it", log, nil)
		rl.SetDynamic(dyn)
		go rl.RunExpiry(ctx, 100*time.Millisecond)
		srv := httptest.NewServer(rl)
		return rl, &rig{&hostrig.Rig{T: t, Srv: srv}}, func() { srv.Close(); cancel(); _ = rl.Close(context.Background()) }
	}
	rl, r, stop := start()
	listed := func(r *rig) string {
		_, body := r.Get("/listTopicManagers")
		return body
	}
	ask := func(r *rig, body string) (int, string) { return r.Post("/admin/topics", "", []byte(body)) }

	if code, _ := r.Submit("tm_b", testutil.BEEF(t, f.Spend(t, 0))); code != 400 {
		t.Fatalf("tm_b before any ask: %d", code)
	}
	// Two asks made together share one reload.
	var wg sync.WaitGroup
	codes := make([]int, 2)
	for i, b := range []string{
		`{"id":"app-b","settings":{"OVERLAY_TOPICS":["tm_b"]},"ttl_seconds":600}`,
		`{"id":"app-c","settings":{"OVERLAY_TOPICS":["tm_c"]},"ttl_seconds":1}`,
	} {
		wg.Add(1)
		go func() { defer wg.Done(); codes[i], _ = ask(r, b) }()
	}
	wg.Wait()
	if codes[0] != 200 || codes[1] != 200 {
		t.Fatalf("asks: %v", codes)
	}
	if l := listed(r); !strings.Contains(l, `"tm_b"`) || !strings.Contains(l, `"tm_c"`) {
		t.Fatalf("listed after the asks: %s", l)
	}
	_, mt := r.Get("/metrics")
	if !strings.Contains(mt, `overlay_go_reloads_total{result="ok"} 1`) {
		t.Fatalf("two asks together, want one reload:\n%s", grep(mt, "overlay_go_reloads_total"))
	}
	if code, body := r.Submit("tm_b", testutil.BEEF(t, f.Spend(t, 0))); code != 200 {
		t.Fatalf("tm_b after the ask: %d %s", code, body)
	}
	// Refused, changing nothing: a host setting, no lifetime, too long a
	// lifetime, a misspelled field (it must not mean "forever"), and an ask
	// over the cap (app-b, app-c, then one more fills 3).
	for name, b := range map[string]string{
		"a host setting":   `{"id":"bad","settings":{"OVERLAY_PORT":["1"]},"ttl_seconds":60}`,
		"no lifetime":      `{"id":"bad","settings":{"OVERLAY_TOPICS":["tm_x"]}}`,
		"too long":         `{"id":"bad","settings":{"OVERLAY_TOPICS":["tm_x"]},"ttl_seconds":7200}`,
		"misspelled field": `{"id":"bad","settings":{"OVERLAY_TOPICS":["tm_x"]},"ttl":60}`,
	} {
		if code, body := ask(r, b); code != 400 {
			t.Errorf("%s: %d %s", name, code, body)
		}
	}
	if code, _ := ask(r, `{"id":"app-d","settings":{"OVERLAY_TOPICS":["tm_d"]},"ttl_seconds":600}`); code != 200 {
		t.Fatalf("a third ask: %d", code)
	}
	if code, body := ask(r, `{"id":"app-e","settings":{"OVERLAY_TOPICS":["tm_e"]},"ttl_seconds":600}`); code != 400 || !strings.Contains(body, "at most 3") {
		t.Fatalf("an ask over the cap: %d %s", code, body)
	}
	// Loopback callers only: the same ask from another address is refused.
	req := httptest.NewRequest(http.MethodPost, "/admin/topics", strings.NewReader(`{"id":"remote","settings":{"OVERLAY_TOPICS":["tm_r"]},"ttl_seconds":60}`))
	req.RemoteAddr = "192.0.2.7:40000"
	rec := httptest.NewRecorder()
	rl.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden && rec.Code != http.StatusNotFound {
		t.Fatalf("a non-loopback ask: %d %s", rec.Code, rec.Body)
	}
	if _, lst := r.Get("/admin/topics"); strings.Contains(lst, "remote") {
		t.Fatal("a non-loopback ask was kept")
	}
	if code, _ := r.Post("/admin/topics", "", nil); code != 400 {
		t.Fatalf("an empty ask: %d", code)
	}
	req2, _ := http.NewRequest(http.MethodDelete, r.Srv.URL+"/admin/topics/app-d", nil)
	if resp, err := http.DefaultClient.Do(req2); err != nil || resp.StatusCode != 200 {
		t.Fatalf("withdraw app-d: %v", err)
	}
	// An ask that does not build is withdrawn, and the rest stays served.
	if code, body := ask(r, `{"id":"orphan","settings":{"OVERLAY_ANYTX_TOPICS":["tm_a"],"OVERLAY_TOPICS":["tm_orphan"]},"ttl_seconds":60}`); code != 400 || !strings.Contains(body, "dropped") {
		t.Fatalf("an ask that does not build: %d %s", code, body)
	}
	_, lst := r.Get("/admin/topics")
	if strings.Contains(lst, "orphan") || !strings.Contains(listed(r), `"tm_b"`) {
		t.Fatalf("after a failed ask: %s / %s", lst, listed(r))
	}
	// app-c lapses after its second.
	deadline := time.Now().Add(10 * time.Second)
	for strings.Contains(listed(r), `"tm_c"`) {
		if time.Now().After(deadline) {
			t.Fatal("a lapsed ask is still served")
		}
		time.Sleep(50 * time.Millisecond)
	}
	// What was asked survives a restart.
	stop()
	_ = rl
	_, r2, stop2 := start()
	defer stop2()
	if l := listed(r2); !strings.Contains(l, `"tm_b"`) || strings.Contains(l, `"tm_c"`) {
		t.Fatalf("listed after a restart: %s", l)
	}
	_, body := r2.Get("/admin/topics")
	var got struct {
		Entries []config.DynamicEntry `json:"entries"`
	}
	if err := json.Unmarshal([]byte(body), &got); err != nil || len(got.Entries) != 1 || got.Entries[0].ID != "app-b" {
		t.Fatalf("GET /admin/topics: %s %v", body, err)
	}
	// Withdrawn: gone.
	req, _ = http.NewRequest(http.MethodDelete, r2.Srv.URL+"/admin/topics/app-b", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != 200 || strings.Contains(listed(r2), `"tm_b"`) {
		t.Fatalf("withdraw: %d %s", resp.StatusCode, listed(r2))
	}
}

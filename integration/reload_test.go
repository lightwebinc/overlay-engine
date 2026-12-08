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

	"github.com/bsv-blockchain/go-sdk/chainhash"

	"github.com/lightwebinc/overlay-engine/internal/config"
	"github.com/lightwebinc/overlay-engine/internal/host"
	"github.com/lightwebinc/overlay-engine/internal/hostrig"
	"github.com/lightwebinc/overlay-engine/internal/testutil"
)

// A topic added to OVERLAY_ENV_FILE is carried after a reload, with no
// restart: listed, admitted, and its earlier rows still answered; a topic
// dropped is refused; an unchanged file changes nothing; settings that need
// a restart are named and not applied; and a file that does not build rolls
// back to the settings that served.
func TestReloadTopics(t *testing.T) {
	f := testutil.NewFixture(t, 0x31)
	hdr := testutil.NewHeaders(200, map[uint32]chainhash.Hash{testutil.SourceHeight: f.Root()})
	t.Cleanup(hdr.Close)
	dir := t.TempDir()
	for k, v := range map[string]string{
		"OVERLAY_STORE_INDEX": "pebble://" + filepath.Join(dir, "index"), "OVERLAY_STORE_BLOBS": "file://" + filepath.Join(dir, "blobs"),
		"OVERLAY_CHAIN_TRACKER_URL": hdr.URL, "OVERLAY_CHAIN_NETWORK": "all", "OVERLAY_GENESIS_HASH": config.GenesisTest,
		"OVERLAY_SPV_FINALITY": "ignore",
	} {
		t.Setenv(k, v)
	}
	envf := filepath.Join(dir, "host.env")
	write := func(s string) {
		t.Helper()
		if err := os.WriteFile(envf, []byte(s), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("OVERLAY_TOPICS=tm_a\nOVERLAY_MODULES=anytx\n")
	t.Setenv("OVERLAY_ENV_FILE", envf)

	src, get, err := config.NewSource()
	if err != nil {
		t.Fatal(err)
	}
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
	srv := httptest.NewServer(rl)
	t.Cleanup(func() { srv.Close(); cancel(); _ = rl.Close(context.Background()) })
	r := &rig{&hostrig.Rig{T: t, Srv: srv}}

	topicsListed := func() map[string]json.RawMessage {
		t.Helper()
		_, body := r.Get("/listTopicManagers")
		var m map[string]json.RawMessage
		if err := json.Unmarshal([]byte(body), &m); err != nil {
			t.Fatal(body, err)
		}
		return m
	}
	tx := f.Spend(t, 0)
	if code, body := r.Submit("tm_a", testutil.BEEF(t, tx)); code != 200 {
		t.Fatalf("before: %d %s", code, body)
	}
	if code, _ := r.Submit("tm_b", testutil.BEEF(t, f.Spend(t, 1))); code != 400 {
		t.Fatalf("tm_b before the reload: %d, want 400", code)
	}

	// Nothing changed: nothing rebuilt.
	res, err := rl.Reload(t.Context())
	if err != nil || res.Changed {
		t.Fatalf("unchanged file: %+v %v", res, err)
	}

	// Add tm_b, and change a setting a reload does not apply.
	write("OVERLAY_TOPICS=tm_a,tm_b\nOVERLAY_MODULES=anytx\nOVERLAY_PORT=9999\n")
	res, err = rl.Reload(t.Context())
	if err != nil || !res.Changed || len(res.Added) != 1 || res.Added[0] != "tm_b" || len(res.Restart) != 1 || res.Restart[0] != "Port" {
		t.Fatalf("add: %+v %v", res, err)
	}
	if rl.Host() == h || rl.Host().Config().Port == 9999 {
		t.Fatal("the next host was not served, or it applied the port")
	}
	if m := topicsListed(); len(m) != 2 {
		t.Fatalf("listed %v, want tm_a and tm_b", m)
	}
	tx2 := f.Spend(t, 1)
	if code, body := r.Submit("tm_b", testutil.BEEF(t, tx2)); code != 200 || !strings.Contains(body, `"tm_b":{"outputsToAdmit":[0,1]`) {
		t.Fatalf("tm_b after the reload: %d %s", code, body)
	}
	// What was admitted before the reload is still answered.
	if n := len(r.lookup(outpoint(tx, 1)).Outputs); n != 1 {
		t.Fatalf("a row admitted before the reload is not answered (%d)", n)
	}
	if code, body := r.Submit("tm_a", testutil.BEEF(t, tx)); code != 200 || body != `{"tm_a":{"outputsToAdmit":[],"coinsToRetain":[]}}` {
		t.Fatalf("the earlier object is not a duplicate after the reload: %d %s", code, body)
	}

	// A file that does not build: a topic no module claims. Rolled back.
	write("OVERLAY_TOPICS=tm_a,tm_b\nOVERLAY_MODULES=anytx\nOVERLAY_ANYTX_TOPICS=tm_a\n")
	res, err = rl.Reload(t.Context())
	if err == nil || !res.RolledBack {
		t.Fatalf("a file that does not build: %+v %v", res, err)
	}
	if code, _ := r.Submit("tm_b", testutil.BEEF(t, f.Spend(t, 2))); code != 200 {
		t.Fatalf("after a rollback the previous topics are not served: %d", code)
	}

	// Drop tm_b.
	write("OVERLAY_TOPICS=tm_a\nOVERLAY_MODULES=anytx\n")
	if res, err = rl.Reload(t.Context()); err != nil || len(res.Removed) != 1 {
		t.Fatalf("drop: %+v %v", res, err)
	}
	if code, _ := r.Submit("tm_b", testutil.BEEF(t, f.Spend(t, 3))); code != 400 {
		t.Fatalf("tm_b after it was dropped: %d, want 400", code)
	}
	_, mt := r.Get("/metrics")
	if !strings.Contains(mt, `overlay_go_reloads_total{result="ok"} 2`) || !strings.Contains(mt, `overlay_go_reloads_total{result="rolled_back"} 1`) {
		t.Fatalf("reload counts:\n%s", grep(mt, "overlay_go_reloads_total"))
	}

	// The admin route answers loopback callers.
	code, body := r.Post("/admin/reload", "", nil)
	if code != 200 || !strings.Contains(body, `"changed":false`) {
		t.Fatalf("POST /admin/reload: %d %s", code, body)
	}
}

// Submissions arriving through a reload are each admitted or answered 503
// (sent again by the bridge), never lost or refused.
func TestReloadUnderLoad(t *testing.T) {
	f := testutil.NewFixture(t, 0x32)
	hdr := testutil.NewHeaders(200, map[uint32]chainhash.Hash{testutil.SourceHeight: f.Root()})
	t.Cleanup(hdr.Close)
	dir := t.TempDir()
	for k, v := range map[string]string{
		"OVERLAY_STORE_INDEX": "pebble://" + filepath.Join(dir, "index"), "OVERLAY_STORE_BLOBS": "file://" + filepath.Join(dir, "blobs"),
		"OVERLAY_CHAIN_TRACKER_URL": hdr.URL, "OVERLAY_CHAIN_NETWORK": "all", "OVERLAY_GENESIS_HASH": config.GenesisTest,
		"OVERLAY_SPV_FINALITY": "ignore",
	} {
		t.Setenv(k, v)
	}
	envf := filepath.Join(dir, "host.env")
	if err := os.WriteFile(envf, []byte("OVERLAY_TOPICS=tm_a\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("OVERLAY_ENV_FILE", envf)
	src, get, _ := config.NewSource()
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
	srv := httptest.NewServer(rl)
	t.Cleanup(func() { srv.Close(); cancel(); _ = rl.Close(context.Background()) })

	const n = 40
	// The fixture has four spendable outputs: the same four objects, again
	// and again; a repeat is a duplicate, answered 200.
	var four [4][]byte
	for i := range four {
		four[i] = testutil.BEEF(t, f.Spend(t, uint32(i)))
	}
	beefs := make([][]byte, n)
	for i := range beefs {
		beefs[i] = four[i%4]
	}
	codes := make([]int, n)
	var wg sync.WaitGroup
	for i := range beefs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				req, _ := http.NewRequest(http.MethodPost, srv.URL+"/submit", strings.NewReader(string(beefs[i])))
				req.Header.Set("x-topics", "tm_a")
				resp, err := http.DefaultClient.Do(req)
				if err != nil {
					codes[i] = -1
					return
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
				if resp.StatusCode != http.StatusServiceUnavailable {
					codes[i] = resp.StatusCode
					return
				}
			}
		}()
	}
	if err := os.WriteFile(envf, []byte("OVERLAY_TOPICS=tm_a,tm_c\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := rl.Reload(t.Context()); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	for i, c := range codes {
		if c != 200 {
			t.Errorf("submission %d answered %d", i, c)
		}
	}
	// Each of the four was admitted exactly once, through the reload: two
	// outputs each, nothing lost, nothing twice.
	r := &rig{&hostrig.Rig{T: t, Srv: srv}}
	if got := len(r.lookup(`{"all":true}`).Outputs); got != 8 {
		t.Fatalf("%d outputs answered after the reload, want 8", got)
	}
	// The pipeline the reload replaced answers 503 at its door; the server
	// now serves the next host.
	if rl.Host() == h {
		t.Fatal("the reload did not serve the next host")
	}
	if code, _ := r.Submit("tm_c", four[0]); code != 200 {
		t.Fatalf("the topic the reload added: %d", code)
	}
}

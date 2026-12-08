package integration

import (
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/lightwebinc/bcommon/termsroute"
	"github.com/lightwebinc/overlay-bridge/pkg/spv"

	"github.com/lightwebinc/overlay-engine/internal/config"
	"github.com/lightwebinc/overlay-engine/internal/hostrig"
	"github.com/lightwebinc/overlay-engine/internal/testutil"
	"github.com/lightwebinc/overlay-engine/pkg/store"
)

// newRigWith is newRig with the configuration adjusted before the start.
func newRigWith(t *testing.T, f *testutil.Fixture, adjust func(c *config.Config)) *rig {
	t.Helper()
	hdr := testutil.NewHeaders(200, map[uint32]chainhash.Hash{testutil.SourceHeight: f.Root()})
	t.Cleanup(hdr.Close)
	dir := t.TempDir()
	r := &rig{&hostrig.Rig{T: t, Hdr: hdr, Dir: dir, Cfg: &config.Config{
		Topics: topics, Modules: []string{"anytx"},
		IndexURL: "pebble://" + filepath.Join(dir, "index"), BlobsURL: "file://" + filepath.Join(dir, "blobs"),
		WALSync: 20 * time.Millisecond, StoreCacheMB: 16, BackupDir: filepath.Join(dir, "backups"), RetentionEvery: time.Hour,
		ChainTrackerURL: hdr.URL, Network: spv.NetworkAll, GenesisHash: config.GenesisTest,
		Finality: spv.FinalityIgnore, VerifyTimeout: 5 * time.Second, ReconcileDepth: 150, ReconcileEvery: time.Hour,
	}}}
	adjust(r.Cfg)
	r.Start()
	t.Cleanup(r.Stop)
	return r
}

func (r *rig) admin(method, path, body string, out any) int {
	r.T.Helper()
	req, _ := http.NewRequest(method, r.Srv.URL+path, strings.NewReader(body))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		r.T.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if out != nil && resp.StatusCode == http.StatusOK {
		if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
			r.T.Fatal(err)
		}
	}
	return resp.StatusCode
}

// TestAdminRoutes: the store's maintenance through the running host: stats,
// the anytx retention (on its topic only), a checkpoint without blobs, gc
// of what drop-topic left; loopback callers only; their metrics.
func TestAdminRoutes(t *testing.T) {
	f := testutil.NewFixture(t, 0x91)
	r := newRigWith(t, f, func(c *config.Config) {
		c.AnytxKeepTopics, c.AnytxKeep = []string{"tm_a"}, 24*time.Hour
	})
	mustSubmit(t, r, "tm_a", testutil.BEEF(t, f.Spend(t, 0)))
	mustSubmit(t, r, "tm_a", testutil.BEEF(t, f.Spend(t, 1)))
	mustSubmit(t, r, "tm_b", testutil.BEEF(t, f.Spend(t, 2)))
	var st store.StatsReport
	if code := r.admin(http.MethodGet, "/admin/stats", "", &st); code != 200 || st.Topics["tm_a"].Outputs != 4 || st.Topics["tm_b"].Outputs != 2 || st.Files != -1 {
		t.Fatalf("stats: %d %+v", code, st)
	}
	time.Sleep(10 * time.Millisecond)
	var dry store.PruneResult
	if code := r.admin(http.MethodPost, "/admin/prune", `{"dry_run":true}`, &dry); code != 200 || dry.Topics["tm_a"].Outputs != 0 {
		t.Fatalf("prune dry run, 24 h: %d %+v", code, dry)
	}
	dry = store.PruneResult{}
	if code := r.admin(http.MethodPost, "/admin/prune", `{"dry_run":true,"keep_hours":0.000001}`, &dry); code != 200 || dry.Topics["tm_a"].Outputs != 4 || dry.Topics["tm_b"] != nil {
		t.Fatalf("prune dry run, 3.6 ms: %d %+v", code, dry)
	}
	if code := r.admin(http.MethodPost, "/admin/prune", `{"keep_hours":-1}`, nil); code != http.StatusBadRequest {
		t.Fatalf("a negative keep: %d", code)
	}
	var pr store.PruneResult
	if code := r.admin(http.MethodPost, "/admin/prune", `{"keep_hours":0.000001}`, &pr); code != 200 || pr.Topics["tm_a"].Outputs != 4 || pr.Topics["tm_a"].Applied != 2 || pr.Transactions != 2 || pr.Blobs != 2 {
		t.Fatalf("prune: %d %+v %+v", code, pr, pr.Topics["tm_a"])
	}
	st = store.StatsReport{}
	if code := r.admin(http.MethodGet, "/admin/stats?files=1", "", &st); code != 200 || st.Topics["tm_a"].Outputs != 0 || st.Topics["tm_b"].Outputs != 2 || st.Files != 1 {
		t.Fatalf("stats after the prune: %d %+v", code, st)
	}
	var ck store.CheckpointResult
	if code := r.admin(http.MethodPost, "/admin/checkpoint", `{"name":"nb","blobs":false}`, &ck); code != 200 || ck.Blobs || ck.Dir == "" || ck.PauseMS <= 0 {
		t.Fatalf("checkpoint: %d %+v", code, ck)
	}
	if _, err := os.Stat(filepath.Join(ck.Dir, "blobs")); !os.IsNotExist(err) {
		t.Fatal("a checkpoint without blobs has a blob snapshot")
	}
	if _, _, err := r.H.Store.DropTopic(t.Context(), "tm_b"); err != nil {
		t.Fatal(err)
	}
	var gc store.GCResult
	if code := r.admin(http.MethodPost, "/admin/gc", `{"dry_run":true}`, &gc); code != 200 || gc.Dropped.Found != 1 || gc.Dropped.Removed != 0 {
		t.Fatalf("gc dry run: %d %+v", code, gc)
	}
	gc = store.GCResult{}
	if code := r.admin(http.MethodPost, "/admin/gc", "{}", &gc); code != 200 || gc.Dropped.Removed != 1 {
		t.Fatalf("gc: %d %+v", code, gc)
	}
	st = store.StatsReport{}
	if code := r.admin(http.MethodGet, "/admin/stats?files=1", "", &st); code != 200 || st.Files != 0 || st.Transactions != 0 {
		t.Fatalf("stats after gc: %d %+v", code, st)
	}
	for _, rt := range []struct{ method, path string }{{"POST", "/admin/gc"}, {"POST", "/admin/prune"}, {"GET", "/admin/stats"}, {"POST", "/admin/checkpoint"}} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(rt.method, rt.path, strings.NewReader(`{"name":"x"}`))
		req.RemoteAddr = "192.0.2.10:4000"
		r.H.Handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("%s from afar: %d", rt.path, rec.Code)
		}
	}
	for series, want := range map[string]string{
		`overlay_go_store_pruned_outputs_total{topic="tm_a"}`:          "4",
		`overlay_go_store_pruned_transactions_total`:                   "2",
		`overlay_go_store_gc_removed_total{class="dropped"}`:           "1",
		`overlay_go_store_checkpoint_pause_seconds_count`:              "1",
		`overlay_go_store_gc_runs_total{mode="dry-run",result="ok"}`:   "1",
		`overlay_go_store_prune_runs_total{result="ok"}`:               "1",
		`overlay_go_store_prune_oldest_seconds{topic="tm_a"}`:          "0",
		`overlay_go_gasp_objects_total{result="expired",topic="tm_a"}`: "0",
	} {
		if got := metric(t, r, series); got != want {
			t.Errorf("%s = %s, want %s", series, got, want)
		}
	}
	// A host whose retention is off answers the prune route 400.
	off := newRigWith(t, f, func(*config.Config) {})
	if code := off.admin(http.MethodPost, "/admin/prune", "", nil); code != http.StatusBadRequest {
		t.Fatalf("prune with the retention off: %d", code)
	}
}

// TestGASPHorizon: a host whose anytx retention keeps tm_a for less than the
// peer's objects' age pulls none of them (they would be pruned again):
// counted expired once, the cursor passing them; tm_b is pulled as ever.
func TestGASPHorizon(t *testing.T) {
	f := testutil.NewFixture(t, 0x93)
	hdr := testutil.NewHeaders(200, map[uint32]chainhash.Hash{testutil.SourceHeight: f.Root()})
	t.Cleanup(hdr.Close)
	a := gaspRig(t, hdr, topics, []string{"anytx"}, nil)
	mustSubmit(t, a, "tm_a", testutil.BEEF(t, f.Spend(t, 0)))
	mustSubmit(t, a, "tm_a", testutil.BEEF(t, f.Spend(t, 1)))
	mustSubmit(t, a, "tm_b", testutil.BEEF(t, f.Spend(t, 2)))
	time.Sleep(10 * time.Millisecond)
	b := gaspRig(t, hdr, topics, []string{"anytx"}, []string{a.Srv.URL})
	b.Stop()
	b.Cfg.AnytxKeepTopics, b.Cfg.AnytxKeep = []string{"tm_a"}, 5*time.Millisecond
	b.Start()
	tally := b.H.Syncer.Round(t.Context())
	if tally.Objects["expired"] != 2 || tally.Objects["admitted"] != 1 || tally.Results["ok"] != 2 {
		t.Fatalf("round: %+v", tally)
	}
	if got := utxos(t, b, "tm_a"); len(got) != 0 {
		t.Fatalf("expired outputs pulled: %v", got)
	}
	if ua, ub := utxos(t, a, "tm_b"), utxos(t, b, "tm_b"); !slices.Equal(ua, ub) {
		t.Fatalf("tm_b:\na %v\nb %v", ua, ub)
	}
	if got := metric(t, b, `overlay_go_gasp_objects_total{result="expired",topic="tm_a"}`); got != "2" {
		t.Fatalf("expired metric: %s", got)
	}
	if again := b.H.Syncer.Round(t.Context()); again.Objects["expired"] != 0 || again.Missing != 0 {
		t.Fatalf("second round: %+v", again)
	}
}

// TestCheckpointRestoreBbox: a checkpoint of a host with bbox's module holds
// its outpoint rows (BBOX_STATE_DIR) at the instant of the index; objects
// admitted after it change both; restored together, the host answers as at
// the checkpoint and the journal is the checkpoint's, byte for byte.
func TestCheckpointRestoreBbox(t *testing.T) {
	v := readBboxVectors(t)
	roots := map[uint32]chainhash.Hash{}
	var tip uint32
	for _, h := range v.Headers {
		root, err := chainhash.NewHashFromHex(h.MerkleRoot)
		if err != nil {
			t.Fatal(err)
		}
		roots[h.Height] = *root
		tip = max(tip, h.Height)
	}
	hdr := testutil.NewHeaders(tip+10, roots)
	t.Cleanup(hdr.Close)
	dir := t.TempDir()
	carried := append(append([]string{}, topics...), v.Topic)
	state := filepath.Join(dir, "bbox-state")
	t.Setenv("OVERLAY_TOPICS", strings.Join(carried, ","))
	t.Setenv("OVERLAY_ANYTX_TOPICS", strings.Join(topics, ","))
	t.Setenv("BBOX_OFFICES", v.Office)
	t.Setenv("BBOX_STATE_DIR", state)
	r := &rig{&hostrig.Rig{T: t, Hdr: hdr, Dir: dir, Cfg: &config.Config{
		Topics: carried, Modules: []string{"anytx", "bbox"},
		IndexURL: "pebble://" + filepath.Join(dir, "index"), BlobsURL: "file://" + filepath.Join(dir, "blobs"),
		WALSync: 20 * time.Millisecond, StoreCacheMB: 16, RetentionEvery: time.Hour, BackupDir: filepath.Join(dir, "backups"),
		StateDirs:       map[string]string{"bbox": state},
		ChainTrackerURL: hdr.URL, Network: spv.NetworkAll, GenesisHash: config.GenesisTest,
		Finality: spv.FinalityIgnore, VerifyTimeout: 5 * time.Second, ReconcileDepth: 150, ReconcileEvery: time.Hour,
	}}}
	r.Start()
	t.Cleanup(r.Stop)
	byName := map[string]string{}
	beefs := map[string][]byte{}
	for _, x := range v.Transactions {
		byName[x.Name] = x.Txid
		b, err := hex.DecodeString(x.Beef)
		if err != nil {
			t.Fatal(err)
		}
		beefs[x.Name] = b
	}
	later := []string{"sweep", "spend-tombstone"}
	for _, x := range v.Transactions {
		if !slices.Contains(later, x.Name) {
			r.Submit(v.Topic, beefs[x.Name])
		}
	}
	ask := func(query map[string]string) string {
		t.Helper()
		q, _ := json.Marshal(map[string]any{"service": "ls_bbox", "query": query})
		code, body := r.Post("/lookup", "", q)
		var a answer
		if code != 200 || json.Unmarshal([]byte(body), &a) != nil {
			t.Fatalf("ls_bbox %v: %d %s", query, code, body)
		}
		var out []string
		for _, o := range a.Outputs {
			b := make([]byte, len(o.Beef))
			for i, x := range o.Beef {
				b[i] = byte(x)
			}
			_, tx, _, err := transaction.ParseBeef(b)
			if err != nil {
				t.Fatal(err)
			}
			out = append(out, tx.TxID().String())
		}
		return strings.Join(out, ",")
	}
	spent := map[string]string{"office": v.Office, "spent": v.SweepRetractsOutpoints[1]}
	receipt := map[string]string{"office": v.Office, "by": v.RecipientIdentityKey, "receiptFor": byName["carrier-envelope-refs"]}
	if got := ask(spent); got != "" {
		t.Fatalf("the sweep is answered before it is admitted: %s", got)
	}
	code, body := r.Post("/admin/checkpoint", "", []byte(`{"name":"before-sweep"}`))
	var ck store.CheckpointResult
	if code != 200 || json.Unmarshal([]byte(body), &ck) != nil || ck.States["bbox"].Files != 1 || ck.BlobFiles == 0 {
		t.Fatalf("checkpoint: %d %s", code, body)
	}
	journalAt, err := os.ReadFile(filepath.Join(state, "outpoints.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	if copied, _ := os.ReadFile(filepath.Join(ck.Dir, store.StatesDir, "bbox", "outpoints.jsonl")); string(copied) != string(journalAt) {
		t.Fatal("the checkpoint's outpoint rows are not the live ones of its instant")
	}
	for _, name := range later {
		r.Submit(v.Topic, beefs[name])
	}
	if got := ask(spent); got != byName["sweep"] {
		t.Fatalf("live, the sweep: %q", got)
	}
	if live, _ := os.ReadFile(filepath.Join(state, "outpoints.jsonl")); len(live) <= len(journalAt) {
		t.Fatal("the sweep wrote no outpoint row")
	}
	wantReceipt := ask(receipt)
	r.Stop()
	res, err := store.Restore(t.Context(), ck.Dir, store.RestoreOptions{IndexURL: r.Cfg.IndexURL, BlobsURL: r.Cfg.BlobsURL,
		States: r.Cfg.StateDirs, KeepLive: []string{termsroute.LedgerFile, termsroute.UnsettleableFile}, Aside: "it"})
	if err != nil || res.States["bbox"].Files != 1 || len(res.Warnings) != 0 {
		t.Fatalf("restore: %+v %v", res, err)
	}
	r.Start()
	if got := ask(spent); got != "" {
		t.Fatalf("restored, the sweep after the checkpoint is answered: %q", got)
	}
	if got := ask(receipt); got != wantReceipt || got == "" {
		t.Fatalf("restored, the receipt: %q, want %q", got, wantReceipt)
	}
	if restored, _ := os.ReadFile(filepath.Join(state, "outpoints.jsonl")); string(restored) != string(journalAt) {
		t.Fatal("the restored outpoint rows are not the checkpoint's")
	}
	// The sweep again: admitted afresh, rows and index together.
	r.Submit(v.Topic, beefs["sweep"])
	if got := ask(spent); got != byName["sweep"] {
		t.Fatalf("the sweep admitted again: %q", got)
	}
	rep, err := r.H.Store.Check(t.Context())
	if err != nil || !rep.OK() {
		t.Fatalf("check: %s %v", rep, err)
	}
}

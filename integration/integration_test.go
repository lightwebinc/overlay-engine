// Package integration runs the whole host (internal/host, exactly what the
// binary runs) on a file-backed store under a temporary directory and a
// stand-in for the bridge's header API. No daemon, no docker: `make
// integration`.
package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-overlay-services/pkg/core/engine"
	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/lightwebinc/overlay-bridge/pkg/spv"

	"github.com/lightwebinc/overlay-engine/internal/config"
	"github.com/lightwebinc/overlay-engine/internal/host"
	"github.com/lightwebinc/overlay-engine/internal/testutil"
	_ "github.com/lightwebinc/overlay-engine/modules/anytx"
	_ "github.com/lightwebinc/overlay-engine/modules/bsecret"
)

var topics = []string{"tm_a", "tm_b"}

type rig struct {
	t   *testing.T
	cfg *config.Config
	hdr *testutil.Headers
	h   *host.Host
	srv *httptest.Server
	dir string
}

func newRig(t *testing.T, f *testutil.Fixture) *rig {
	t.Helper()
	hdr := testutil.NewHeaders(200, map[uint32]chainhash.Hash{testutil.SourceHeight: f.Root()})
	t.Cleanup(hdr.Close)
	dir := t.TempDir()
	r := &rig{t: t, hdr: hdr, dir: dir, cfg: &config.Config{
		Topics: topics, Modules: []string{"anytx"},
		IndexURL: "pebble://" + filepath.Join(dir, "index"), BlobsURL: "file://" + filepath.Join(dir, "blobs"),
		WALSync: 20 * time.Millisecond, StoreCacheMB: 16, BackupDir: filepath.Join(dir, "backups"), RetentionEvery: time.Hour,
		ChainTrackerURL: hdr.URL, Network: spv.NetworkAll, GenesisHash: config.GenesisTest,
		Finality: spv.FinalityIgnore, VerifyTimeout: 5 * time.Second, ReconcileDepth: 150, ReconcileEvery: time.Hour,
	}}
	r.start()
	t.Cleanup(r.stop)
	return r
}

func (r *rig) start() {
	r.t.Helper()
	h, err := host.New(r.t.Context(), r.cfg, "it", slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		r.t.Fatal(err)
	}
	if !h.Probe(r.t.Context()) {
		r.t.Fatal("host not ready")
	}
	r.h, r.srv = h, httptest.NewServer(h.Handler)
}

func (r *rig) stop() {
	if r.srv != nil {
		r.srv.Close()
		_ = r.h.Close(context.Background())
		r.srv, r.h = nil, nil
	}
}

func (r *rig) restart() { r.stop(); r.start() }

func (r *rig) post(path, topicsHdr string, body []byte) (int, string) {
	r.t.Helper()
	req, _ := http.NewRequest(http.MethodPost, r.srv.URL+path, bytes.NewReader(body))
	if topicsHdr != "" {
		req.Header.Set("x-topics", topicsHdr)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		r.t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

func (r *rig) submit(topicsHdr string, beef []byte) (int, string) {
	return r.post("/submit", topicsHdr, beef)
}

func (r *rig) get(path string) (int, string) {
	resp, err := http.Get(r.srv.URL + path)
	if err != nil {
		r.t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

type answer struct {
	Type    string `json:"type"`
	Outputs []struct {
		Beef        []int  `json:"beef"`
		OutputIndex uint32 `json:"outputIndex"`
	} `json:"outputs"`
}

func (r *rig) lookup(query string) answer {
	r.t.Helper()
	code, body := r.post("/lookup", "", []byte(`{"service":"ls_anytx","query":`+query+`}`))
	if code != 200 {
		r.t.Fatalf("lookup %s: %d %s", query, code, body)
	}
	var a answer
	if err := json.Unmarshal([]byte(body), &a); err != nil {
		r.t.Fatal(err)
	}
	return a
}

func outpoint(tx *transaction.Transaction, i int) string {
	return fmt.Sprintf(`{"outpoint":"%s.%d"}`, tx.TxID().String(), i)
}

func grep(s, sub string) string {
	var out []string
	for _, l := range strings.Split(s, "\n") {
		if strings.Contains(l, sub) {
			out = append(out, l)
		}
	}
	return strings.Join(out, "\n")
}

// mined attaches a proof placing tx alone in block height (root = txid) and
// tells the header stand-in.
func mined(t *testing.T, r *rig, tx *transaction.Transaction, height, tip uint32) {
	t.Helper()
	mp, err := transaction.NewMerklePathFromCoinbaseTxid(tx.TxID(), height)
	if err != nil {
		t.Fatal(err)
	}
	tx.MerklePath = mp
	r.hdr.Set(height, *tx.TxID(), tip)
}

// TestSubmitLookupRestart: valid and invalid BEEF, the STEAK and lookup
// shapes, a duplicate (empty arrays, as the TypeScript host), a spend, two
// topics, and a host restart.
func TestSubmitLookupRestart(t *testing.T) {
	f := testutil.NewFixture(t, 0x21)
	r := newRig(t, f)

	tx := f.Spend(t, 0)
	code, body := r.submit("tm_a", testutil.BEEF(t, tx))
	if code != 200 || body != `{"tm_a":{"outputsToAdmit":[0,1],"coinsToRetain":[]}}` {
		t.Fatalf("valid submit: %d %s", code, body)
	}
	a := r.lookup(outpoint(tx, 1))
	if a.Type != "output-list" || len(a.Outputs) != 1 || a.Outputs[0].OutputIndex != 1 {
		t.Fatalf("lookup: %+v", a)
	}
	raw := make([]byte, len(a.Outputs[0].Beef))
	for i, v := range a.Outputs[0].Beef {
		raw[i] = byte(v)
	}
	_, got, gotID, err := transaction.ParseBeef(raw)
	if err != nil || got == nil || !gotID.IsEqual(tx.TxID()) {
		t.Fatalf("lookup BEEF does not carry the admitted transaction: %v", err)
	}

	// Invalid: a bad script, garbage, a proof against a root the header
	// store does not hold, an uncarried topic. Each refused, nothing stored.
	bad := f.Spend(t, 1)
	bad.Inputs[0].UnlockingScript = f.Spend(t, 2).Inputs[0].UnlockingScript
	if code, body := r.submit("tm_a", testutil.BEEF(t, bad)); code != 400 || !strings.Contains(body, "refused") {
		t.Fatalf("bad script: %d %s", code, body)
	}
	if code, _ := r.submit("tm_a", []byte("not a beef at all")); code != 400 {
		t.Fatalf("garbage: %d", code)
	}
	foreign := testutil.NewFixture(t, 0x22).Spend(t, 0)
	if code, body := r.submit("tm_a", testutil.BEEF(t, foreign)); code != 400 || !strings.Contains(body, "merkle") {
		t.Fatalf("unknown root: %d %s", code, body)
	}
	if code, _ := r.submit("tm_zz", testutil.BEEF(t, tx)); code != 400 {
		t.Fatalf("uncarried topic: %d", code)
	}
	if n := len(r.lookup(outpoint(bad, 0)).Outputs); n != 0 {
		t.Fatal("a refused object was admitted")
	}

	// Duplicate: the ordinary path answers empty arrays for the topic.
	code, dup := r.submit("tm_a", testutil.BEEF(t, tx))
	if code != 200 || dup != `{"tm_a":{"outputsToAdmit":[],"coinsToRetain":[]}}` {
		t.Fatalf("duplicate: %d %s", code, dup)
	}
	_, mt := r.get("/metrics")
	if !strings.Contains(mt, `overlay_go_admissions_total{topic="tm_a"} 2`) || !strings.Contains(mt, `overlay_go_duplicates_total{topic="tm_a"} 1`) {
		t.Fatalf("a duplicate was counted as an admission:\n%s\n%s", grep(mt, "overlay_go_admissions_total{"), grep(mt, "overlay_go_duplicates_total{"))
	}

	// A committed-record carrier (non-final by design) is admitted.
	carrier := f.Carrier(t, 3)
	if code, body := r.submit(`["tm_a","tm_b"]`, testutil.BEEF(t, carrier)); code != 200 ||
		body != `{"tm_a":{"outputsToAdmit":[0],"coinsToRetain":[]},"tm_b":{"outputsToAdmit":[0],"coinsToRetain":[]}}` {
		t.Fatalf("carrier on two topics: %d %s", code, body)
	}

	// A spend of an admitted output: the spent outpoint leaves the answers.
	spend := transaction.NewTransaction()
	spend.AddInputFromTx(tx, 0, f.Unlocker())
	spend.AddOutput(&transaction.TransactionOutput{Satoshis: 48_000, LockingScript: tx.Outputs[0].LockingScript})
	if err := spend.Sign(); err != nil {
		t.Fatal(err)
	}
	if code, body := r.submit("tm_a", testutil.BEEF(t, spend)); code != 200 {
		t.Fatalf("spend: %d %s", code, body)
	}
	if n := len(r.lookup(outpoint(tx, 0)).Outputs); n != 0 {
		t.Fatalf("a spent outpoint is still answered (%d)", n)
	}
	if n := len(r.lookup(outpoint(tx, 1)).Outputs); n != 1 {
		t.Fatal("the unspent sibling vanished")
	}
	before := len(r.lookup(`{"all":true}`).Outputs)

	// Restart: everything admitted is still there, and the duplicate answer
	// is unchanged.
	r.restart()
	if n := len(r.lookup(`{"all":true}`).Outputs); n != before || n != 3 {
		t.Fatalf("after restart %d outputs, before %d, want 3 (tx.1, carrier.0, spend.0)", n, before)
	}
	if code, again := r.submit("tm_a", testutil.BEEF(t, tx)); code != 200 || again != dup {
		t.Fatalf("duplicate after restart: %d %s, before %s", code, again, dup)
	}

	// Metrics: every stage of an admission was observed, and the store's
	// families exist.
	_, metrics := r.get("/metrics")
	for _, s := range []string{"parse", "merkle", "scripts", "fee", "admit", "payload", "commit"} {
		if !strings.Contains(metrics, `overlay_go_admission_stage_seconds_count{stage="`+s+`"}`) {
			t.Fatalf("stage %s missing", s)
		}
	}
	for _, s := range []string{`overlay_go_store_info{blobs="file",index="pebble"} 1`, `overlay_go_store_op_seconds_count{op="insert"}`, "overlay_go_store_wal_syncs_total"} {
		if !strings.Contains(metrics, s) {
			t.Fatalf("store metric %s missing", s)
		}
	}
}

// TestOrdinaryPath: the store is the plain interface, the engine takes its
// ordinary path, and the data is where the URLs say.
func TestOrdinaryPath(t *testing.T) {
	f := testutil.NewFixture(t, 0x31)
	r := newRig(t, f)
	if engine.GetAdmissionStorage(r.h.Engine.Storage) != nil {
		t.Fatal("engine storage advertises the admission capability")
	}
	tx := f.Spend(t, 0)
	if code, body := r.submit("tm_a,tm_b", testutil.BEEF(t, tx)); code != 200 {
		t.Fatalf("%d %s", code, body)
	}
	var blobs []string
	_ = filepath.WalkDir(filepath.Join(r.dir, "blobs"), func(p string, d os.DirEntry, _ error) error {
		if d != nil && !d.IsDir() {
			blobs = append(blobs, p)
		}
		return nil
	})
	if len(blobs) != 1 || !strings.HasSuffix(blobs[0], tx.TxID().String()+".beef") {
		t.Fatalf("blob files: %v (one per txid, whatever the topics)", blobs)
	}
	if _, err := os.Stat(filepath.Join(r.dir, "index", "LOCK")); err != nil {
		t.Fatalf("no pebble index: %v", err)
	}
	rep, err := r.h.Store.Check(t.Context())
	if err != nil || !rep.OK() || rep.Outputs != 4 || rep.Transactions != 1 {
		t.Fatalf("check: %s %v", rep, err)
	}
}

// TestReorg: an admitted proven output is Validated by reconciliation from
// the header store and Invalidated when that height's root changes.
func TestReorg(t *testing.T) {
	f := testutil.NewFixture(t, 0x41)
	r := newRig(t, f)
	tx := f.Spend(t, 0)
	mined(t, r, tx, 150, 200)
	if code, body := r.submit("tm_a", testutil.BEEF(t, tx)); code != 200 {
		t.Fatalf("%d %s", code, body)
	}
	o, err := r.h.Store.FindOutput(t.Context(), &transaction.Outpoint{Txid: *tx.TxID()}, nil, nil, false)
	if err != nil || o == nil || o.BlockHeight != 150 || o.MerkleRoot == nil || o.MerkleState != engine.MerkleStateUnmined {
		t.Fatalf("stored coordinates: %+v %v", o, err)
	}
	if err := r.h.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	ops, err := r.h.Store.FindOutpointsByMerkleState(t.Context(), "tm_a", engine.MerkleStateValidated, 10)
	if err != nil || len(ops) != 2 {
		t.Fatalf("validated: %v %v", ops, err)
	}
	// The block at 150 is replaced.
	r.hdr.Set(150, chainhash.Hash{7}, 201)
	if err := r.h.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	if ops, _ := r.h.Store.FindOutpointsByMerkleState(t.Context(), "tm_a", engine.MerkleStateInvalidated, 10); len(ops) != 2 {
		t.Fatalf("invalidated: %v", ops)
	}
	_, mt := r.get("/metrics")
	if !strings.Contains(mt, `overlay_go_reconcile_tip_height 201`) {
		t.Fatalf("tip: %s", grep(mt, "reconcile"))
	}
}

// TestRetention: through the host, the blob of a spent-and-proven
// transaction goes (the engine's ordinary path REMOVES a spent output's row
// unless the manager retains the coin, so the transaction's meta carries the
// proof height from the removed row); the lookup of the unspent stays.
func TestRetention(t *testing.T) {
	f := testutil.NewFixture(t, 0x51)
	r := newRig(t, f)
	tx := f.Spend(t, 0)
	mined(t, r, tx, 150, 200)
	if code, body := r.submit("tm_a", testutil.BEEF(t, tx)); code != 200 {
		t.Fatalf("%d %s", code, body)
	}
	if err := r.h.Reconcile(t.Context()); err != nil {
		t.Fatal(err) // proven before it is spent
	}
	spend := transaction.NewTransaction()
	spend.AddInputFromTx(tx, 0, f.Unlocker())
	spend.AddInputFromTx(tx, 1, f.Unlocker())
	spend.AddOutput(&transaction.TransactionOutput{Satoshis: 90_000, LockingScript: tx.Outputs[0].LockingScript})
	if err := spend.Sign(); err != nil {
		t.Fatal(err)
	}
	if code, body := r.submit("tm_a", testutil.BEEF(t, spend)); code != 200 {
		t.Fatalf("spend: %d %s", code, body)
	}
	if m, _ := r.h.Store.Index.Tx(t.Context(), *tx.TxID()); m == nil || !m.AllSpent || m.ProvenHeight != 150 || m.DeletedHeight != 200 {
		t.Fatalf("meta after the engine removed the spent rows: %+v", m)
	}
	if res, err := r.h.Store.Retention(t.Context(), 240, 100); err != nil || res.Unlinked != 0 {
		t.Fatalf("too shallow: %+v %v", res, err)
	}
	res, err := r.h.Store.Retention(t.Context(), 400, 100)
	if err != nil || res.Unlinked != 1 {
		t.Fatalf("retention: %+v %v", res, err)
	}
	if ok, _ := r.h.Store.Blobs.Has(t.Context(), *tx.TxID()); ok {
		t.Fatal("blob still held")
	}
	if ok, _ := r.h.Store.Blobs.Has(t.Context(), *spend.TxID()); !ok {
		t.Fatal("the unspent spender's blob went")
	}
	if n := len(r.lookup(`{"all":true}`).Outputs); n != 1 {
		t.Fatalf("lookup all: %d", n)
	}
	if m, _ := r.h.Store.Index.Tx(t.Context(), *tx.TxID()); m == nil || m.Blob {
		t.Fatalf("meta after retention: %+v", m)
	}
	_, mt := r.get("/metrics")
	if !strings.Contains(mt, `overlay_go_store_retention_blobs_unlinked_total 1`) {
		t.Fatalf("metrics: %s", grep(mt, "retention"))
	}
}

// TestBackupRestore: POST /admin/checkpoint from loopback writes a store
// a second host opens and answers from; a remote caller is refused.
func TestBackupRestore(t *testing.T) {
	f := testutil.NewFixture(t, 0x61)
	r := newRig(t, f)
	for i := 0; i < 3; i++ {
		if code, body := r.submit("tm_a", testutil.BEEF(t, f.Spend(t, uint32(i)))); code != 200 { //nolint:gosec // small
			t.Fatalf("%d %s", code, body)
		}
	}
	code, body := r.post("/admin/checkpoint", "", []byte(`{"name":"it-1"}`))
	if code != 200 {
		t.Fatalf("checkpoint: %d %s", code, body)
	}
	var ans struct {
		Dir string `json:"dir"`
	}
	_ = json.Unmarshal([]byte(body), &ans)
	if ans.Dir != filepath.Join(r.cfg.BackupDir, "it-1") {
		t.Fatalf("dir %q", ans.Dir)
	}
	for _, bad := range []string{`{"name":"../x"}`, `{"name":"a/b"}`, `{"name":""}`, `{"name":"it-1"}`} {
		if code, _ := r.post("/admin/checkpoint", "", []byte(bad)); code == 200 {
			t.Fatalf("%s accepted", bad)
		}
	}
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/admin/checkpoint", strings.NewReader(`{"name":"remote"}`))
	req.RemoteAddr = "192.0.2.10:4000"
	r.h.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("remote checkpoint: %d", rec.Code)
	}
	if code, body := r.submit("tm_a", testutil.BEEF(t, f.Spend(t, 3))); code != 200 {
		t.Fatalf("%d %s", code, body) // after the checkpoint: not in it
	}

	cfg := *r.cfg
	cfg.IndexURL = "pebble://" + filepath.Join(ans.Dir, "index")
	cfg.BlobsURL = "file://" + filepath.Join(ans.Dir, "blobs")
	cfg.BackupDir = ""
	restored := &rig{t: t, hdr: r.hdr, cfg: &cfg, dir: ans.Dir}
	restored.start()
	defer restored.stop()
	if n := len(restored.lookup(`{"all":true}`).Outputs); n != 6 {
		t.Fatalf("restored answers %d outputs, want 6 (three admissions of two)", n)
	}
	if n := len(r.lookup(`{"all":true}`).Outputs); n != 8 {
		t.Fatalf("live answers %d, want 8", n)
	}
	rep, err := restored.h.Store.Check(t.Context())
	if err != nil || !rep.OK() || rep.Blobs != 3 {
		t.Fatalf("restored check: %s %v", rep, err)
	}
	if code, _ := restored.post("/admin/checkpoint", "", []byte(`{"name":"x"}`)); code != 404 {
		t.Fatalf("checkpoint route without a backup dir: %d", code)
	}
}

// TestConcurrentSubmits: parallel submissions on one topic all admit once.
func TestConcurrentSubmits(t *testing.T) {
	f := testutil.NewFixture(t, 0x71)
	r := newRig(t, f)
	const n = 4
	var wg sync.WaitGroup
	codes := make([]int, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			codes[i], _ = r.submit("tm_a", testutil.BEEF(t, f.Spend(t, uint32(i)))) //nolint:gosec // small
		}(i)
	}
	wg.Wait()
	for i, c := range codes {
		if c != 200 {
			t.Fatalf("submit %d: %d", i, c)
		}
	}
	if got := len(r.lookup(`{"all":true}`).Outputs); got != 2*n {
		t.Fatalf("%d outputs, want %d", got, 2*n)
	}
	_, mt := r.get("/metrics")
	if !strings.Contains(mt, fmt.Sprintf(`overlay_go_admissions_total{topic="tm_a"} %d`, 2*n)) {
		t.Fatalf("%s", grep(mt, "admissions_total"))
	}
}

// TestBsecretMounts mounts bsecret's module beside anytx from the
// environment, with anytx on the other topics: ls_bsecret answers through
// the engine (an empty output-list for a crypt it carries, a refusal for a
// class it prices), its terms route listens on BSECRET_LISTEN, and a
// tm_bsecret_ topic left to anytx is refused at mount.
func TestBsecretMounts(t *testing.T) {
	f := testutil.NewFixture(t, 9)
	hdr := testutil.NewHeaders(200, map[uint32]chainhash.Hash{testutil.SourceHeight: f.Root()})
	t.Cleanup(hdr.Close)
	dir := t.TempDir()
	crypt := "example_crypt_hmqzvtkwrx"
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	listen := l.Addr().String()
	_ = l.Close()
	for k, v := range map[string]string{
		"OVERLAY_TOPICS": strings.Join(append(append([]string{}, topics...), "tm_bsecret_"+crypt), ","), "OVERLAY_ANYTX_TOPICS": strings.Join(topics, ","),
		"BSECRET_CRYPTS": crypt, "BSECRET_STATE_DIR": filepath.Join(dir, "bsecret"), "BSECRET_HEADERS_URL": hdr.URL,
		"BSECRET_LISTEN": listen, "BSECRET_PRICES": "audit=20,audit-after=20", "BSECRET_PAYEE_KEY": strings.Repeat("07", 32),
	} {
		t.Setenv(k, v)
	}
	r := &rig{t: t, hdr: hdr, dir: dir, cfg: &config.Config{
		Topics: append(append([]string{}, topics...), "tm_bsecret_"+crypt), Modules: []string{"anytx", "bsecret"},
		IndexURL: "pebble://" + filepath.Join(dir, "index"), BlobsURL: "file://" + filepath.Join(dir, "blobs"),
		WALSync: 20 * time.Millisecond, StoreCacheMB: 16, RetentionEvery: time.Hour,
		ChainTrackerURL: hdr.URL, Network: spv.NetworkAll, GenesisHash: config.GenesisTest,
		Finality: spv.FinalityIgnore, VerifyTimeout: 5 * time.Second, ReconcileDepth: 150, ReconcileEvery: time.Hour,
	}}
	r.start()
	t.Cleanup(r.stop)
	org := "02" + strings.Repeat("ab", 31) + "01"
	code, body := r.post("/lookup", "", []byte(`{"service":"ls_bsecret","query":{"crypt":"`+crypt+`","vaultsOf":"`+org+`"}}`))
	if code != 200 || body != `{"type":"output-list","outputs":[]}` {
		t.Fatalf("ls_bsecret: %d %s", code, body)
	}
	code, body = r.post("/lookup", "", []byte(`{"service":"ls_bsecret","query":{"crypt":"`+crypt+`","audit":"`+org+`","vault":"`+strings.Repeat("00", 32)+`"}}`))
	if code != 400 || !strings.Contains(body, "priced on this host") {
		t.Fatalf("a priced class through the engine: %d %s", code, body)
	}
	// anytx still answers its own topics.
	if code, _ := r.post("/lookup", "", []byte(`{"service":"ls_anytx","query":{"all":true}}`)); code != 200 {
		t.Fatal("ls_anytx")
	}
	var terms *http.Response
	for i := 0; i < 50 && terms == nil; i++ {
		terms, err = http.Get("http://" + listen + "/ls_bsecret/terms")
		if err != nil {
			time.Sleep(50 * time.Millisecond)
		}
	}
	if terms == nil {
		t.Fatal("the terms route did not listen")
	}
	tb, _ := io.ReadAll(terms.Body)
	terms.Body.Close()
	if terms.StatusCode != 200 || string(tb) != `{"service":"ls_bsecret","terms":1,"classes":[{"class":"audit","satoshis":20},{"class":"audit-after","satoshis":20}]}` {
		t.Fatalf("terms: %d %s", terms.StatusCode, tb)
	}
	// A tm_bsecret_ topic left to anytx is refused at mount.
	r.stop()
	t.Setenv("OVERLAY_ANYTX_TOPICS", strings.Join(r.cfg.Topics, ","))
	if _, err := host.New(t.Context(), r.cfg, "it", slog.New(slog.NewTextHandler(io.Discard, nil))); err == nil || !strings.Contains(err.Error(), "claimed by both") {
		t.Fatalf("two managers on one topic: %v", err)
	}
	t.Setenv("OVERLAY_ANYTX_TOPICS", strings.Join(topics, ","))
	t.Setenv("BSECRET_LISTEN", "")
	t.Setenv("BSECRET_PRICES", "")
	t.Setenv("OVERLAY_TOPICS", strings.Join(append(append([]string{}, topics...), "tm_bsecret_"+crypt, "tm_bsecret_other_abcdefghij"), ","))
	r.cfg.Topics = append(r.cfg.Topics, "tm_bsecret_other_abcdefghij")
	if _, err := host.New(t.Context(), r.cfg, "it", slog.New(slog.NewTextHandler(io.Discard, nil))); err == nil || !strings.Contains(err.Error(), "BSECRET_CRYPTS does not configure it") {
		t.Fatalf("a crypt topic nobody configures: %v", err)
	}
}

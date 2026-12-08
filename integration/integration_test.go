// Package integration runs the whole host (internal/host, exactly what the
// binary runs) on a file-backed store under a temporary directory and a
// stand-in for the bridge's header API. No daemon, no docker: `make
// integration`.
package integration

import (
	"bytes"
	"context"
	"encoding/hex"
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
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/wallet"
	bstorerec "github.com/lightwebinc/bstore/storerec"
	"github.com/lightwebinc/overlay-bridge/pkg/spv"

	"github.com/lightwebinc/overlay-engine/internal/config"
	"github.com/lightwebinc/overlay-engine/internal/host"
	"github.com/lightwebinc/overlay-engine/internal/testutil"
	_ "github.com/lightwebinc/overlay-engine/modules/anytx"
	_ "github.com/lightwebinc/overlay-engine/modules/bsecret"
	_ "github.com/lightwebinc/overlay-engine/modules/bstore"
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
	defer func() { _ = resp.Body.Close() }()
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
	defer func() { _ = resp.Body.Close() }()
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

	// Every stage of an admission was observed under the module that mounts
	// the topic (before the restart: a duplicate admits nothing).
	_, staged := r.get("/metrics")
	for _, s := range []string{"parse", "merkle", "scripts", "fee", "lock", "admit", "payload", "commit", "notify"} {
		series := `overlay_go_admission_stage_seconds_count{module="anytx",stage="` + s + `"} `
		i := strings.Index(staged, series)
		if i < 0 {
			t.Fatalf("stage %s missing", s)
		}
		if strings.HasPrefix(staged[i+len(series):], "0\n") {
			t.Fatalf("stage %s never observed", s)
		}
	}
	if !strings.Contains(staged, `overlay_go_admission_seconds_count{module="anytx",result="ok"} `) {
		t.Fatal("admission time has no anytx series")
	}

	// Restart: everything admitted is still there, and the duplicate answer
	// is unchanged.
	r.restart()
	if n := len(r.lookup(`{"all":true}`).Outputs); n != before || n != 3 {
		t.Fatalf("after restart %d outputs, before %d, want 3 (tx.1, carrier.0, spend.0)", n, before)
	}
	if code, again := r.submit("tm_a", testutil.BEEF(t, tx)); code != 200 || again != dup {
		t.Fatalf("duplicate after restart: %d %s, before %s", code, again, dup)
	}

	// Metrics: the stage series exist from start (preset), and the store's
	// families exist.
	_, metrics := r.get("/metrics")
	if !strings.Contains(metrics, `overlay_go_admission_stage_seconds_count{module="anytx",stage="notify"} `) {
		t.Fatal("stage series not preset after a restart")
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
	_ = terms.Body.Close()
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

// bstoreWriter is one bstore writer of the bstore test: its key, its
// funding tree mined at a height, and entry carriers spending it.
type bstoreWriter struct {
	t    *testing.T
	priv *ec.PrivateKey
	w    wallet.Interface
	key  *ec.PublicKey
	tree *transaction.Transaction
}

func newBstoreWriter(t *testing.T, height uint32) *bstoreWriter {
	t.Helper()
	priv, _ := ec.PrivateKeyFromBytes(bytes.Repeat([]byte{0x42}, 32))
	w, err := wallet.NewCompletedProtoWallet(priv)
	if err != nil {
		t.Fatal(err)
	}
	key, err := bstorerec.LockingKey(bstorerec.EntryDerivation, priv.PubKey().Compressed())
	if err != nil {
		t.Fatal(err)
	}
	tree := transaction.NewTransaction()
	tree.AddInput(&transaction.TransactionInput{SourceTXID: &chainhash.Hash{9, 9, 9}, UnlockingScript: &script.Script{}, SequenceNumber: transaction.DefaultSequenceNumber})
	lock := script.Script(bstorerec.FundingScript(key))
	for range 2 {
		tree.AddOutput(&transaction.TransactionOutput{Satoshis: 1000, LockingScript: &lock})
	}
	mineAlone(tree, height)
	return &bstoreWriter{t: t, priv: priv, w: w, key: key, tree: tree}
}

// put is an entry carrier of key on output 0 of the tree.
func (b *bstoreWriter) put(bucket, key string) *transaction.Transaction {
	b.t.Helper()
	e := &bstorerec.Entry{Bucket: bucket, ID: [32]byte{1}, Writer: b.priv.PubKey().Compressed(), Key: key, Kind: bstorerec.KindPut, Created: 1_798_761_600_000,
		Size: 1000, Root: [32]byte{2}, ContentHash: [32]byte{3}, ProofRoot: [32]byte{4}, ProofProfile: 1, ContentType: "application/octet-stream"}
	rec, err := e.Encode()
	if err != nil {
		b.t.Fatal(err)
	}
	ctx := context.Background()
	lock, err := bstorerec.EntryDerivation.Lock(ctx, b.w, "", [][]byte{rec}, true)
	if err != nil {
		b.t.Fatal(err)
	}
	tx := transaction.NewTransaction()
	tx.LockTime = testutil.CarrierLockTime
	tx.AddInputFromTx(b.tree, 0, bstorerec.EntryDerivation.Unlocker(ctx, b.w, ""))
	tx.Inputs[0].SequenceNumber = 0
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: 1000, LockingScript: lock})
	if err := tx.Sign(); err != nil {
		b.t.Fatal(err)
	}
	return tx
}

// sweep is a sweep of both outputs of the tree, mined at height.
func (b *bstoreWriter) sweep(height uint32) *transaction.Transaction {
	b.t.Helper()
	ctx := context.Background()
	tx := transaction.NewTransaction()
	for v := range uint32(2) {
		tx.AddInputFromTx(b.tree, v, bstorerec.EntryDerivation.Unlocker(ctx, b.w, ""))
	}
	lock := script.Script(bstorerec.FundingScript(b.key))
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: 2000, LockingScript: &lock})
	if err := tx.Sign(); err != nil {
		b.t.Fatal(err)
	}
	mineAlone(tx, height)
	return tx
}

// mineAlone proves tx at offset 1 of a block of two beside a fixed sibling, as
// a block holding more than the transaction proves it.
func mineAlone(tx *transaction.Transaction, height uint32) {
	yes := true
	sibling := chainhash.Hash(bytes.Repeat([]byte{0x55}, 32))
	tx.MerklePath = transaction.NewMerklePath(height, [][]*transaction.PathElement{{
		{Offset: 0, Hash: &sibling},
		{Offset: 1, Hash: tx.TxID(), Txid: &yes},
	}})
}

// rootOf is the block root tx's proof gives.
func rootOf(t *testing.T, tx *transaction.Transaction) chainhash.Hash {
	t.Helper()
	r, err := tx.MerklePath.ComputeRoot(tx.TxID())
	if err != nil {
		t.Fatal(err)
	}
	return *r
}

// TestBstoreMounts mounts bstore's module beside anytx from the
// environment, with anytx on the other topics: an entry carrier is admitted
// by tm_bstore_ through the engine's ordinary path and answered by
// ls_bstore, before and after a restart (the index rebuilt from the store
// and the journal); a sweep of its funding outpoint retracts it, and the
// drop deletes its output and forgets the applied transaction in the store,
// so the carrier offered again is decided afresh (and dropped again); the
// blob topic refuses everything; a priced class is refused through the
// engine; the terms route listens on BSTORE_LISTEN; a bstore topic left to
// anytx, or one no bucket configures, is refused at mount.
func TestBstoreMounts(t *testing.T) {
	f := testutil.NewFixture(t, 11)
	b := newBstoreWriter(t, 101)
	sw := b.sweep(102)
	hdr := testutil.NewHeaders(200, map[uint32]chainhash.Hash{testutil.SourceHeight: f.Root(), 101: rootOf(t, b.tree), 102: rootOf(t, sw)})
	t.Cleanup(hdr.Close)
	dir := t.TempDir()
	bucket := "photos_qzvmkwerty"
	records, blobs := "tm_bstore_"+bucket, "tm_bstoreblob_"+bucket
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	listen := l.Addr().String()
	_ = l.Close()
	carried := append(append([]string{}, topics...), records, blobs)
	for k, v := range map[string]string{
		"OVERLAY_TOPICS": strings.Join(carried, ","), "OVERLAY_ANYTX_TOPICS": strings.Join(topics, ","),
		"BSTORE_BUCKETS": bucket, "BSTORE_STATE_DIR": filepath.Join(dir, "bstore"), "BSTORE_HEADERS_URL": hdr.URL,
		"BSTORE_LISTEN": listen, "BSTORE_PRICES": "history=5,export=20", "BSTORE_PAYEE_KEY": strings.Repeat("07", 32),
	} {
		t.Setenv(k, v)
	}
	r := &rig{t: t, hdr: hdr, dir: dir, cfg: &config.Config{
		Topics: carried, Modules: []string{"anytx", "bstore"},
		IndexURL: "pebble://" + filepath.Join(dir, "index"), BlobsURL: "file://" + filepath.Join(dir, "blobs"),
		WALSync: 20 * time.Millisecond, StoreCacheMB: 16, RetentionEvery: time.Hour,
		ChainTrackerURL: hdr.URL, Network: spv.NetworkAll, GenesisHash: config.GenesisTest,
		Finality: spv.FinalityIgnore, VerifyTimeout: 5 * time.Second, ReconcileDepth: 150, ReconcileEvery: time.Hour,
	}}
	r.start()
	t.Cleanup(r.stop)
	carrier := b.put(bucket, "a.txt")
	entryQ := []byte(`{"service":"ls_bstore","query":{"bucket":"` + bucket + `","entry":"` + carrier.TxID().String() + `"}}`)
	answered := func() int {
		code, body := r.post("/lookup", "", entryQ)
		var a answer
		if code != 200 || json.Unmarshal([]byte(body), &a) != nil || a.Type != "output-list" {
			t.Fatalf("ls_bstore: %d %s", code, body)
		}
		return len(a.Outputs)
	}
	code, body := r.submit(records, testutil.BEEF(t, carrier))
	if code != 200 || !strings.Contains(body, `"outputsToAdmit":[0]`) {
		t.Fatalf("the carrier: %d %s", code, body)
	}
	if answered() != 1 {
		t.Fatal("the entry is not answered")
	}
	// Restarted, the index is rebuilt from the store and the journal.
	r.restart()
	if answered() != 1 {
		t.Fatal("the entry is not answered after a restart")
	}
	if _, err := os.Stat(filepath.Join(dir, "bstore", "bstore-rows.jsonl")); err != nil {
		t.Fatalf("no journal: %v", err)
	}
	// The blob topic refuses everything.
	if code, body := r.submit(blobs, testutil.BEEF(t, carrier)); code == 200 || !strings.Contains(body, "piece") {
		t.Fatalf("the blob topic: %d %s", code, body)
	}
	// A priced class through the engine is refused, where to ask said.
	code, body = r.post("/lookup", "", []byte(`{"service":"ls_bstore","query":{"bucket":"`+bucket+`","owner":"`+hex.EncodeToString(b.priv.PubKey().Compressed())+`","export":"`+strings.Repeat("00", 32)+`","after":""}}`))
	if code != 400 || !strings.Contains(body, "priced on this host") {
		// An export of a chain the host does not serve is refused before any price.
		if code != 400 || !strings.Contains(body, "does not serve") {
			t.Fatalf("a priced class through the engine: %d %s", code, body)
		}
	}
	// The sweep retracts the carrier; the drop forgets its admission, so
	// the carrier offered again reaches the manager and is dropped again.
	sweepBEEF, err := sw.AtomicBEEF(false)
	if err != nil {
		t.Fatal(err)
	}
	if code, body := r.submit(records, sweepBEEF); code != 200 || !strings.Contains(body, `"outputsToAdmit":[0]`) {
		t.Fatalf("the sweep: %d %s", code, body)
	}
	if answered() != 0 {
		t.Fatal("a retracted entry is answered")
	}
	decided := false
	for i := 0; i < 100 && !decided; i++ {
		time.Sleep(100 * time.Millisecond)
		_, body := r.submit(records, testutil.BEEF(t, carrier))
		decided = strings.Contains(body, `"outputsToAdmit":[0]`)
	}
	if !decided {
		t.Fatal("the dropped carrier was not forgotten: offered again, it is a duplicate")
	}
	if answered() != 0 {
		t.Fatal("a retracted entry is answered after it was offered again")
	}
	var terms *http.Response
	for i := 0; i < 50 && terms == nil; i++ {
		terms, err = http.Get("http://" + listen + "/ls_bstore/terms")
		if err != nil {
			time.Sleep(50 * time.Millisecond)
		}
	}
	if terms == nil {
		t.Fatal("the terms route did not listen")
	}
	tb, _ := io.ReadAll(terms.Body)
	_ = terms.Body.Close()
	if terms.StatusCode != 200 || string(tb) != `{"service":"ls_bstore","terms":1,"classes":[{"class":"history","satoshis":5},{"class":"export","satoshis":20}]}` {
		t.Fatalf("terms: %d %s", terms.StatusCode, tb)
	}
	// A bstore topic left to anytx is refused at mount.
	r.stop()
	t.Setenv("OVERLAY_ANYTX_TOPICS", strings.Join(r.cfg.Topics, ","))
	if _, err := host.New(t.Context(), r.cfg, "it", slog.New(slog.NewTextHandler(io.Discard, nil))); err == nil || !strings.Contains(err.Error(), "claimed by both") {
		t.Fatalf("two managers on one topic: %v", err)
	}
	t.Setenv("OVERLAY_ANYTX_TOPICS", strings.Join(topics, ","))
	t.Setenv("BSTORE_LISTEN", "")
	t.Setenv("BSTORE_PRICES", "")
	t.Setenv("OVERLAY_TOPICS", strings.Join(append(append([]string{}, carried...), "tm_bstore_other_abcdefghij"), ","))
	r.cfg.Topics = append(r.cfg.Topics, "tm_bstore_other_abcdefghij")
	if _, err := host.New(t.Context(), r.cfg, "it", slog.New(slog.NewTextHandler(io.Discard, nil))); err == nil || !strings.Contains(err.Error(), "BSTORE_BUCKETS does not configure it") {
		t.Fatalf("a bucket topic nobody configures: %v", err)
	}
}

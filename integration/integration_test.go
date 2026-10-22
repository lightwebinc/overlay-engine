//go:build integration

// Package integration runs the whole host (internal/host, exactly what the
// binary runs) against a real MongoDB replica set and a stand-in for the
// bridge's header API. scripts/integration.sh starts a one-node replica set
// in docker, runs this, and removes it.
//
//	OVERLAY_TEST_MONGO_URI        required, e.g. mongodb://127.0.0.1:27047/?directConnection=true
//	OVERLAY_TEST_MONGO_CONTAINER  the container, for the crash and backup tests
package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-overlay-services/pkg/core/engine"
	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/lightwebinc/overlay-bridge/pkg/spv"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/lightwebinc/overlay-engine/internal/config"
	"github.com/lightwebinc/overlay-engine/internal/host"
	"github.com/lightwebinc/overlay-engine/internal/pipeline"
	"github.com/lightwebinc/overlay-engine/internal/testutil"
	_ "github.com/lightwebinc/overlay-engine/modules/anytx"
)

var topics = []string{"tm_a", "tm_b"}

type rig struct {
	t   *testing.T
	cfg *config.Config
	hdr *testutil.Headers
	h   *host.Host
	srv *httptest.Server
}

func mongoURI(t *testing.T) string {
	u := os.Getenv("OVERLAY_TEST_MONGO_URI")
	if u == "" {
		t.Skip("OVERLAY_TEST_MONGO_URI unset (run scripts/integration.sh)")
	}
	return u
}

func newRig(t *testing.T, db string, f *testutil.Fixture) *rig {
	t.Helper()
	hdr := testutil.NewHeaders(200, map[uint32]chainhash.Hash{testutil.SourceHeight: f.Root()})
	t.Cleanup(hdr.Close)
	r := &rig{t: t, hdr: hdr, cfg: &config.Config{
		Topics: topics, Modules: []string{"anytx"},
		MongoURI: mongoURI(t), MongoDatabase: db, MongoLease: 31 * time.Second,
		ChainTrackerURL: hdr.URL, Network: spv.NetworkAll, GenesisHash: config.GenesisTest, NodeID: "it-node",
		Finality: spv.FinalityIgnore, VerifyTimeout: 5 * time.Second, ReconcileDepth: 150, ReconcileEvery: time.Hour,
	}}
	dropDB(t, db)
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

func dropDB(t *testing.T, db string) {
	t.Helper()
	c, err := mongo.Connect(options.Client().ApplyURI(mongoURI(t)))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Disconnect(context.Background())
	if err := c.Database(db).Drop(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func count(t *testing.T, db, coll string, filter bson.D) int64 {
	t.Helper()
	c, err := mongo.Connect(options.Client().ApplyURI(mongoURI(t)))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Disconnect(context.Background())
	n, err := c.Database(db).Collection(coll).CountDocuments(t.Context(), filter)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func collections(t *testing.T, db string) []string {
	t.Helper()
	c, err := mongo.Connect(options.Client().ApplyURI(mongoURI(t)))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Disconnect(context.Background())
	names, err := c.Database(db).ListCollectionNames(t.Context(), bson.D{})
	if err != nil {
		t.Fatal(err)
	}
	return names
}

// TestSubmitLookupRestart: valid and invalid BEEF, the STEAK and lookup
// shapes, a duplicate, a spend, two topics, and a host restart.
func TestSubmitLookupRestart(t *testing.T) {
	f := testutil.NewFixture(t, 0x21)
	r := newRig(t, "goengine_it_main", f)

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
	// store does not hold. Each refused, nothing stored.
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

	// Duplicate: the admission path answers a retry with its saved receipt.
	code, dup := r.submit("tm_a", testutil.BEEF(t, tx))
	t.Logf("duplicate submit answered %d %s", code, dup)
	if code != 200 {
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
	spend.AddInputFromTx(tx, 0, mustUnlock(t, f, tx))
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

	// Metrics: every stage of a committed admission was observed.
	_, metrics := r.get("/metrics")
	for _, s := range []string{"parse", "merkle", "scripts", "fee", "admit", "payload", "commit"} {
		if !strings.Contains(metrics, `overlay_go_admission_stage_seconds_count{stage="`+s+`"}`) {
			t.Fatalf("stage %s missing", s)
		}
	}
	t.Logf("stage counts after restart:\n%s", grep(metrics, "overlay_go_admission_stage_seconds_count"))
}

func mustUnlock(t *testing.T, f *testutil.Fixture, _ *transaction.Transaction) transaction.UnlockingScriptTemplate {
	return f.Unlocker()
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

func grep(s, sub string) string {
	var out []string
	for _, l := range strings.Split(s, "\n") {
		if strings.Contains(l, sub) {
			out = append(out, l)
		}
	}
	return strings.Join(out, "\n")
}

// TestAdmissionPath proves the submit went through overlay-admission-v1
// (receipts, operations and outbox written by CommitAdmission), not the
// legacy commit, and records what the outbox holds.
func TestAdmissionPath(t *testing.T) {
	const db = "goengine_it_adm"
	f := testutil.NewFixture(t, 0x31)
	r := newRig(t, db, f)
	if engine.GetAdmissionStorage(r.h.Engine.Storage) == nil {
		t.Fatal("engine storage does not advertise the admission capability")
	}
	tx := f.Spend(t, 0)
	if code, body := r.submit("tm_a,tm_b", testutil.BEEF(t, tx)); code != 200 {
		t.Fatalf("%d %s", code, body)
	}
	names := collections(t, db)
	t.Logf("collections: %v", names)
	var outbox string
	for _, n := range names {
		if strings.Contains(n, "outbox") {
			outbox = n
		}
	}
	if outbox == "" {
		t.Fatal("no outbox collection: the admission path did not run")
	}
	lookupIntents := count(t, db, outbox, bson.D{{Key: "kind", Value: string(engine.AdmissionOutboxLookup)}})
	pending := count(t, db, outbox, bson.D{{Key: "state", Value: "pending"}})
	t.Logf("outbox: %d lookup intents, %d pending (nothing in upstream drains them)", lookupIntents, pending)
	if lookupIntents == 0 {
		t.Fatal("no lookup intents recorded")
	}
	// The host's operation key is the engine's: reconciling it finds the
	// committed admission and its receipt (the recovery path depends on it).
	key, err := pipeline.OperationKey(r.h.Store.Scope(), tx.TxID(), []string{"tm_b", "tm_a", "tm_b"})
	if err != nil {
		t.Fatal(err)
	}
	res, err := r.h.Store.ReconcileAdmission(t.Context(), key, nil)
	if err != nil || res.State != engine.AdmissionCommitStateCommitted || res.Receipt == nil {
		t.Fatalf("reconcile by the host's key: %+v %v", res, err)
	}
	t.Logf("receipt: durability=%s propagation=%s steak=%s", res.Receipt.Durability, res.Receipt.Propagation, res.Receipt.Steak)
}

// TestReconcileDriverUpstreamGap: the host drives ReconcileMerkleRoot from
// the header store for every carried topic (ruling #55), skipping heights the
// store does not hold. It is also a TRIPWIRE for an upstream gap at v1.3.8:
// the MongoDB store never writes an output's block height or merkle root on
// the admission path (and no path writes the root), so reconciliation cannot
// validate or invalidate anything yet. When this test fails because outputs
// became Validated, upstream has closed the gap: turn it into a reorg test.
func TestReconcileDriverUpstreamGap(t *testing.T) {
	f := testutil.NewFixture(t, 0x41)
	r := newRig(t, "goengine_it_reorg", f)
	if code, body := r.submit("tm_a", testutil.BEEF(t, f.Src)); code != 200 { // the mined source, with its proof
		t.Fatalf("%d %s", code, body)
	}
	state := func(s engine.MerkleState) int {
		ops, err := r.h.Store.FindOutpointsByMerkleState(t.Context(), "tm_a", s, 100)
		if err != nil {
			t.Fatal(err)
		}
		return len(ops)
	}
	if err := r.h.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	r.hdr.Set(testutil.SourceHeight, chainhash.Hash{0xde, 0xad}, 201) // a reorg of the source's block
	if err := r.h.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	_, mt := r.get("/metrics")
	t.Logf("%s", grep(mt, "overlay_go_reconcile"))
	if !strings.Contains(mt, `overlay_go_reconcile_heights_total{result="ok"} 4`) {
		t.Fatal("the driver did not reconcile the held height for both topics on both tips")
	}
	u, v, i := state(engine.MerkleStateUnmined), state(engine.MerkleStateValidated), state(engine.MerkleStateInvalidated)
	t.Logf("proven source after two reconciles: unmined=%d validated=%d invalidated=%d", u, v, i)
	if u != 4 || v != 0 || i != 0 {
		t.Fatalf("upstream behavior changed (unmined=%d validated=%d invalidated=%d): revisit the reconcile test", u, v, i)
	}
}

func docker(t *testing.T, args ...string) string {
	t.Helper()
	out, err := exec.Command("docker", args...).CombinedOutput()
	if err != nil {
		t.Fatalf("docker %v: %v: %s", args, err, out)
	}
	return string(out)
}

func container(t *testing.T) string {
	c := os.Getenv("OVERLAY_TEST_MONGO_CONTAINER")
	if c == "" {
		t.Skip("OVERLAY_TEST_MONGO_CONTAINER unset")
	}
	return c
}

func waitReady(t *testing.T, r *rig) {
	t.Helper()
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		if r.h.Probe(t.Context()) {
			return
		}
		time.Sleep(500 * time.Millisecond)
	}
	t.Fatal("mongod did not come back")
}

// TestCrashMidCommit kills mongod while submissions are in flight, brings it
// back, and resubmits: every object ends up admitted exactly once, with no
// half-admitted object (an output without its transaction, or the reverse).
func TestCrashMidCommit(t *testing.T) {
	c := container(t)
	const db = "goengine_it_crash"
	f := testutil.NewFixture(t, 0x51)
	r := newRig(t, db, f)
	txs := []*transaction.Transaction{f.Spend(t, 0), f.Spend(t, 1), f.Spend(t, 2), f.Spend(t, 3)}

	results := make(chan string, len(txs))
	for _, tx := range txs {
		go func(b []byte) {
			code, body := r.submit("tm_a", b)
			results <- fmt.Sprintf("%d %s", code, body)
		}(testutil.BEEF(t, tx))
	}
	time.Sleep(15 * time.Millisecond)
	docker(t, "kill", "-s", "KILL", c)
	for range txs {
		t.Logf("in flight across the crash: %s", <-results)
	}
	docker(t, "start", c)
	waitReady(t, r)
	for i, tx := range txs {
		var code int
		var body string
		// A commit cut off mid-flight is pending until its lease (31 s here)
		// expires; the host then reconciles it and submits afresh.
		start := time.Now()
		for try := 0; try < 90; try++ {
			if code, body = r.submit("tm_a", testutil.BEEF(t, tx)); code == 200 {
				break
			}
			time.Sleep(time.Second)
		}
		t.Logf("resubmit %d: %d after %s", i, code, time.Since(start).Round(time.Second))
		if code != 200 || body != `{"tm_a":{"outputsToAdmit":[0,1],"coinsToRetain":[]}}` {
			t.Fatalf("resubmit %d after the crash: %d %s", i, code, body)
		}
	}
	_, mt := r.get("/metrics")
	t.Logf("%s", grep(mt, "overlay_go_admission_recoveries_total{"))
	all := r.lookup(`{"all":true}`)
	if len(all.Outputs) != 2*len(txs) {
		t.Fatalf("%d outputs after recovery, want %d", len(all.Outputs), 2*len(txs))
	}
	for _, tx := range txs {
		outs, err := r.h.Store.FindOutputsForTransaction(t.Context(), tx.TxID(), true)
		if err != nil {
			t.Fatal(err)
		}
		if len(outs) != 2 {
			t.Fatalf("%s: %d outputs stored, want 2", tx.TxID(), len(outs))
		}
		for _, o := range outs {
			if o.Beef == nil {
				t.Fatalf("%s: output without its transaction", tx.TxID())
			}
		}
	}
}

// TestBackupRestore: mongodump of a live database, mongorestore under a new
// name, and a host on the restored copy answers the same.
func TestBackupRestore(t *testing.T) {
	c := container(t)
	f := testutil.NewFixture(t, 0x61)
	r := newRig(t, "goengine_it_bk", f)
	for i := uint32(0); i < 3; i++ {
		if code, body := r.submit("tm_a", testutil.BEEF(t, f.Spend(t, i))); code != 200 {
			t.Fatalf("%d %s", code, body)
		}
	}
	want := r.lookup(`{"all":true}`)
	dropDB(t, "goengine_it_restored")
	docker(t, "exec", c, "sh", "-c", "mongodump --port 27047 --db goengine_it_bk --archive=/tmp/goengine-bk.archive --quiet")
	docker(t, "exec", c, "sh", "-c", "mongorestore --port 27047 --archive=/tmp/goengine-bk.archive --nsFrom 'goengine_it_bk.*' --nsTo 'goengine_it_restored.*' --quiet && rm -f /tmp/goengine-bk.archive")

	r.stop()
	r.cfg.MongoDatabase = "goengine_it_restored"
	r.start()
	got := r.lookup(`{"all":true}`)
	if len(got.Outputs) != len(want.Outputs) || len(got.Outputs) != 6 {
		t.Fatalf("restored %d outputs, original %d", len(got.Outputs), len(want.Outputs))
	}
	for i := range got.Outputs {
		if got.Outputs[i].OutputIndex != want.Outputs[i].OutputIndex || len(got.Outputs[i].Beef) != len(want.Outputs[i].Beef) {
			t.Fatalf("output %d differs after restore", i)
		}
	}
	// The restored database keeps admitting.
	if code, body := r.submit("tm_a", testutil.BEEF(t, f.Spend(t, 3))); code != 200 {
		t.Fatalf("admit after restore: %d %s", code, body)
	}
}

// TestConcurrentSubmits: independent objects submitted at once to one topic.
func TestConcurrentSubmits(t *testing.T) {
	f := testutil.NewFixture(t, 0x71)
	r := newRig(t, "goengine_it_conc", f)
	results := make(chan string, 4)
	for i := uint32(0); i < 4; i++ {
		go func(b []byte) {
			code, body := r.submit("tm_a", b)
			results <- fmt.Sprintf("%d %s", code, body)
		}(testutil.BEEF(t, f.Spend(t, i)))
	}
	ok := 0
	for range 4 {
		s := <-results
		t.Logf("concurrent: %s", s)
		if strings.HasPrefix(s, "200 ") {
			ok++
		}
	}
	t.Logf("%d of 4 concurrent submits admitted", ok)
	if ok != 4 {
		t.Fatalf("concurrent submits to one topic: %d of 4 admitted", ok)
	}
	_, mt := r.get("/metrics")
	t.Logf("%s", grep(mt, "overlay_go_commit_conflicts_total "))
	// Each object sent again, one at a time, until it is admitted.
	for i := uint32(0); i < 4; i++ {
		start := time.Now()
		var code int
		var body string
		tries := 0
		for tries < 200 {
			tries++
			if code, body = r.submit("tm_a", testutil.BEEF(t, f.Spend(t, i))); code == 200 {
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		t.Logf("resubmit %d: %d after %d tries, %s: %s", i, code, tries, time.Since(start).Round(time.Millisecond), body)
	}
}

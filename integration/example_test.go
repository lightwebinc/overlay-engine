package integration

import (
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/lightwebinc/overlay-bridge/pkg/spv"

	"github.com/lightwebinc/overlay-engine/internal/config"
	"github.com/lightwebinc/overlay-engine/internal/testutil"
	"github.com/lightwebinc/overlay-engine/modules/example"
)

// TestExampleModule runs the module docs/modules.md walks through
// (modules/example) through the engine's whole path, beside anytx: its
// manager admits the data-carrier output and not the payment, its lookup
// service answers the admitted outpoint, and its index comes back from the
// store's rows at a restart.
func TestExampleModule(t *testing.T) {
	f := testutil.NewFixture(t, 0x75)
	hdr := testutil.NewHeaders(200, map[uint32]chainhash.Hash{testutil.SourceHeight: f.Root()})
	t.Cleanup(hdr.Close)
	dir := t.TempDir()
	t.Setenv("OVERLAY_ANYTX_TOPICS", "tm_a")
	r := &rig{t: t, hdr: hdr, dir: dir, cfg: &config.Config{
		Topics: []string{"tm_a", example.Topic}, Modules: []string{"anytx", example.Name},
		IndexURL: "pebble://" + filepath.Join(dir, "index"), BlobsURL: "file://" + filepath.Join(dir, "blobs"),
		WALSync: 20 * time.Millisecond, StoreCacheMB: 16, RetentionEvery: time.Hour,
		ChainTrackerURL: hdr.URL, Network: spv.NetworkAll, GenesisHash: config.GenesisTest,
		Finality: spv.FinalityIgnore, VerifyTimeout: 5 * time.Second, ReconcileDepth: 150, ReconcileEvery: time.Hour,
	}}
	r.start()
	t.Cleanup(r.stop)

	// One data carrier and one payment.
	tx := transaction.NewTransaction()
	tx.AddInputFromTx(f.Src, 0, f.Unlocker())
	data := script.Script{script.OpFALSE, script.OpRETURN, 0x02, 'h', 'i'}
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: 0, LockingScript: &data})
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: 49_000, LockingScript: f.Src.Outputs[0].LockingScript})
	if err := tx.Sign(); err != nil {
		t.Fatal(err)
	}
	code, body := r.submit("tm_a,"+example.Topic, testutil.BEEF(t, tx))
	if code != 200 || !strings.Contains(body, `"tm_example":{"outputsToAdmit":[0],`) || !strings.Contains(body, `"tm_a":{"outputsToAdmit":[0,1],`) {
		t.Fatalf("submit: %d %s", code, body)
	}
	want := `"outpoints":["` + tx.TxID().String() + `.0"]`
	ask := func() string {
		code, body := r.post("/lookup", "", []byte(`{"service":"ls_example","query":{}}`))
		if code != 200 {
			t.Fatalf("lookup: %d %s", code, body)
		}
		return body
	}
	if got := ask(); !strings.Contains(got, want) {
		t.Fatalf("lookup: %s, want %s", got, want)
	}
	if got := metric(t, r, `example_admitted_total`); got != "1" {
		t.Fatalf("example_admitted_total: %s", got)
	}
	r.restart()
	if got := ask(); !strings.Contains(got, want) {
		t.Fatalf("after a restart: %s, want %s", got, want)
	}
}

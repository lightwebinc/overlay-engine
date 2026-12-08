package integration

import (
	"strings"
	"testing"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/overlay-engine/internal/testutil"
	"github.com/lightwebinc/overlay-engine/modules/example"
	"github.com/lightwebinc/overlay-engine/pkg/hosttest"
)

// TestExampleModule runs the module docs/modules.md walks through
// (modules/example) through the engine's whole path, beside anytx: its
// manager admits the data-carrier output and not the payment, its lookup
// service answers the admitted outpoint, and its index comes back from the
// store's rows at a restart. It is written on pkg/hosttest alone, as a
// module's test in its own repository is (the fixture stands for that
// repository's own transactions).
func TestExampleModule(t *testing.T) {
	f := testutil.NewFixture(t, 0x75)
	h := hosttest.New(t, hosttest.Options{
		Modules:  []string{"anytx", example.Name},
		Settings: map[string]string{"OVERLAY_TOPICS": "tm_a," + example.Topic, "OVERLAY_ANYTX_TOPICS": "tm_a"},
		Headers:  hosttest.NewHeaders(t, 200, map[uint32]chainhash.Hash{testutil.SourceHeight: f.Root()}),
	})

	// One data carrier and one payment.
	tx := transaction.NewTransaction()
	tx.AddInputFromTx(f.Src, 0, f.Unlocker())
	data := script.Script{script.OpFALSE, script.OpRETURN, 0x02, 'h', 'i'}
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: 0, LockingScript: &data})
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: 49_000, LockingScript: f.Src.Outputs[0].LockingScript})
	if err := tx.Sign(); err != nil {
		t.Fatal(err)
	}
	code, body := h.Submit("tm_a,"+example.Topic, testutil.BEEF(t, tx))
	if code != 200 || !strings.Contains(body, `"tm_example":{"outputsToAdmit":[0],`) || !strings.Contains(body, `"tm_a":{"outputsToAdmit":[0,1],`) {
		t.Fatalf("submit: %d %s", code, body)
	}
	want := `"outpoints":["` + tx.TxID().String() + `.0"]`
	ask := func() string {
		code, body := h.Lookup(example.LookupName, `{}`)
		if code != 200 {
			t.Fatalf("lookup: %d %s", code, body)
		}
		return body
	}
	if got := ask(); !strings.Contains(got, want) {
		t.Fatalf("lookup: %s, want %s", got, want)
	}
	if _, metrics := h.Get("/metrics"); !strings.Contains(metrics, "\nexample_admitted_total 1\n") {
		t.Fatalf("example_admitted_total: %s", grep(metrics, "example_admitted_total"))
	}
	h.Restart()
	if got := ask(); !strings.Contains(got, want) {
		t.Fatalf("after a restart: %s, want %s", got, want)
	}
}

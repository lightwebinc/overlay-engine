package integration

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/overlay-engine/internal/testutil"
	"github.com/lightwebinc/overlay-engine/modules/example"
	"github.com/lightwebinc/overlay-engine/pkg/hosttest"
)

// TestTornBlobAtStart is the power loss of a host with the blob fsync off:
// the rows of two transactions survived and their blob files did not (one
// empty, one garbage). The host starts (the module's restore no longer
// fails on them), counts both, has removed their rows, and the same
// transactions submitted again are admitted, stored and served whole.
func TestTornBlobAtStart(t *testing.T) {
	f := testutil.NewFixture(t, 0x76)
	h := hosttest.New(t, hosttest.Options{
		Modules:  []string{"anytx", example.Name},
		Settings: map[string]string{"OVERLAY_TOPICS": "tm_a," + example.Topic, "OVERLAY_ANYTX_TOPICS": "tm_a"},
		Headers:  hosttest.NewHeaders(t, 200, map[uint32]chainhash.Hash{testutil.SourceHeight: f.Root()}),
	})
	topics := "tm_a," + example.Topic
	var txs []*transaction.Transaction
	for vout := range uint32(2) {
		tx := transaction.NewTransaction()
		tx.AddInputFromTx(f.Src, vout, f.Unlocker())
		data := script.Script{script.OpFALSE, script.OpRETURN, 0x01, byte('a' + vout)}
		tx.AddOutput(&transaction.TransactionOutput{Satoshis: 0, LockingScript: &data})
		if err := tx.Sign(); err != nil {
			t.Fatal(err)
		}
		if code, body := h.Submit(topics, testutil.BEEF(t, tx)); code != 200 || !strings.Contains(body, `"tm_example":{"outputsToAdmit":[0],`) {
			t.Fatalf("submit: %d %s", code, body)
		}
		txs = append(txs, tx)
	}
	held := func() string {
		t.Helper()
		code, body := h.Lookup(example.LookupName, `{}`)
		if code != 200 {
			t.Fatalf("lookup: %d %s", code, body)
		}
		return body
	}
	served := func(tx *transaction.Transaction) bool {
		t.Helper()
		code, body := h.Lookup("ls_anytx", `{"outpoint":"`+tx.TxID().String()+`.0"}`)
		if code != 200 {
			t.Fatalf("lookup: %d %s", code, body)
		}
		var a answer
		if err := json.Unmarshal([]byte(body), &a); err != nil {
			t.Fatal(err)
		}
		if len(a.Outputs) == 0 {
			return false
		}
		raw := make([]byte, len(a.Outputs[0].Beef))
		for i, v := range a.Outputs[0].Beef {
			raw[i] = byte(v)
		}
		_, got, id, err := transaction.ParseBeef(raw)
		if err != nil || got == nil || !id.IsEqual(tx.TxID()) {
			t.Fatalf("served BEEF is not the transaction: %v", err)
		}
		return true
	}
	for _, tx := range txs {
		if !served(tx) || !strings.Contains(held(), tx.TxID().String()+".0") {
			t.Fatal("not admitted")
		}
	}

	blob := func(tx *transaction.Transaction) string {
		hex := tx.TxID().String()
		return filepath.Join(h.Dir(), "blobs", hex[:2], hex[2:4], hex+".beef")
	}
	if err := os.Truncate(blob(txs[0]), 0); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(blob(txs[1]), []byte{0xde, 0xad, 0xbe, 0xef, 0x01, 0x02}, 0o640); err != nil {
		t.Fatal(err)
	}
	h.Restart() // the module's restore reads both rows with their BEEF

	if _, mt := h.Get("/metrics"); !strings.Contains(mt, "\noverlay_go_store_blob_torn_total 2\n") {
		t.Fatalf("torn not counted: %s", grep(mt, "blob_torn"))
	}
	if got := held(); strings.Contains(got, txs[0].TxID().String()) || strings.Contains(got, txs[1].TxID().String()) {
		t.Fatalf("a torn object was restored: %s", got)
	}
	for _, tx := range txs {
		if served(tx) {
			t.Fatal("a torn object is served")
		}
	}
	if set, _ := filepath.Glob(filepath.Join(h.Dir(), "blobs", "torn", "*.torn")); len(set) != 2 {
		t.Fatalf("set aside: %v", set)
	}

	// The plane or a peer brings them again: admitted, stored, served.
	for _, tx := range txs {
		code, body := h.Submit(topics, testutil.BEEF(t, tx))
		if code != 200 || !strings.Contains(body, `"tm_example":{"outputsToAdmit":[0],`) || !strings.Contains(body, `"tm_a":{"outputsToAdmit":[0],`) {
			t.Fatalf("admitted again: %d %s", code, body)
		}
		if !served(tx) || !strings.Contains(held(), tx.TxID().String()+".0") {
			t.Fatal("not served after admitted again")
		}
	}
	h.Restart()
	for _, tx := range txs {
		if !served(tx) || !strings.Contains(held(), tx.TxID().String()+".0") {
			t.Fatal("not restored after admitted again")
		}
	}
}

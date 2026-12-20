package module

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/bsv-blockchain/go-sdk/overlay"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/overlay-engine/internal/testutil"
	"github.com/lightwebinc/overlay-engine/pkg/store"
)

// TestRestoreSeamTornRow: a module's point read through the restore seam
// answers a torn blob's row as absent, never as a row without BEEF; the
// engine's own point read keeps the row (without BEEF) so a spend of it is
// recorded.
func TestRestoreSeamTornRow(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	st, err := store.Open(ctx, store.Config{IndexURL: "pebble://" + filepath.Join(dir, "index"), BlobsURL: "file://" + filepath.Join(dir, "blobs"), CacheMB: 16})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	f := testutil.NewFixture(t, 0x77)
	whole, torn := f.Spend(t, 0), f.Spend(t, 1)
	for _, tx := range []*transaction.Transaction{whole, torn} {
		beef, _, _, err := transaction.ParseBeef(testutil.BEEF(t, tx))
		if err != nil {
			t.Fatal(err)
		}
		if err := st.InsertOutputs(ctx, "tm_a", tx.TxID(), []uint32{0, 1}, nil, beef, nil); err != nil {
			t.Fatal(err)
		}
		if err := st.InsertAppliedTransaction(ctx, &overlay.AppliedTransaction{Txid: tx.TxID(), Topic: "tm_a"}); err != nil {
			t.Fatal(err)
		}
	}
	hex := torn.TxID().String()
	if err := os.Truncate(filepath.Join(dir, "blobs", hex[:2], hex[2:4], hex+".beef"), 0); err != nil {
		t.Fatal(err)
	}
	seam := &restoreStorage{st: st}
	if o, err := seam.FindOutput(ctx, &transaction.Outpoint{Txid: *torn.TxID(), Index: 0}, "tm_a"); err != nil || o != nil {
		t.Fatalf("module read of a torn row: %+v %v", o, err)
	}
	if o, err := seam.FindOutput(ctx, &transaction.Outpoint{Txid: *whole.TxID(), Index: 0}, "tm_a"); err != nil || o == nil || len(o.Beef) == 0 {
		t.Fatalf("module read of a whole row: %+v %v", o, err)
	}
	if o, err := st.FindOutput(ctx, &transaction.Outpoint{Txid: *torn.TxID(), Index: 0}, nil, nil, true); err != nil || o == nil || o.Beef != nil {
		t.Fatalf("engine read of a torn row: %+v %v", o, err)
	}
}

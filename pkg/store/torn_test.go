package store

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/bsv-blockchain/go-sdk/transaction"
	promtest "github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/lightwebinc/overlay-engine/internal/metrics"
	"github.com/lightwebinc/overlay-engine/internal/testutil"
)

func blobPath(s *Store, tx *transaction.Transaction) string {
	_, p := s.Blobs.(*fileBlobs).path(*tx.TxID())
	return p
}

func applied(t *testing.T, s *Store, topic string, tx *transaction.Transaction) bool {
	t.Helper()
	ok, err := s.Index.HasApplied(t.Context(), *tx.TxID(), topic)
	if err != nil {
		t.Fatal(err)
	}
	return ok
}

// TestTornBlob: an empty blob and a garbage blob behind live rows are never
// served and never fail a read: the read skips their rows, counts them,
// removes their unspent rows and applied records, sets the files aside and
// rewinds the topic's GASP cursors once; the same transactions admitted
// again are stored and served whole. A spent row of a torn transaction
// stays, without a blob.
func TestTornBlob(t *testing.T) {
	forEach(t, func(t *testing.T, backend string) {
		ctx := t.Context()
		dir := t.TempDir()
		idx, blobs := urls(backend, dir)
		m := metrics.New(nil)
		s, err := Open(ctx, Config{IndexURL: idx, BlobsURL: blobs, Network: "all", Genesis: genesis, CacheMB: 16, Metrics: m})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		f := testutil.NewFixture(t, 0x5a)
		empty, garbage, whole, half := f.Spend(t, 0), f.Spend(t, 1), f.Spend(t, 2), f.Spend(t, 3)
		for _, tx := range []*transaction.Transaction{empty, garbage, whole, half} {
			admit(t, s, "tm_a", tx)
		}
		if err := s.MarkUTXOsAsSpent(ctx, []*transaction.Outpoint{op(half, 0)}, "tm_a", whole.TxID()); err != nil {
			t.Fatal(err)
		}
		const peer = "http://peer.example:8280"
		if err := s.UpdateLastInteraction(ctx, peer, "tm_a", 123); err != nil {
			t.Fatal(err)
		}
		if err := os.Truncate(blobPath(s, empty), 0); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(blobPath(s, garbage), []byte("not a beef at all"), 0o640); err != nil {
			t.Fatal(err)
		}
		if err := os.Truncate(blobPath(s, half), 0); err != nil {
			t.Fatal(err)
		}

		rep, err := s.Check(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if rep.OK() || len(rep.TornBlobs) != 3 || len(rep.MissingBlobs) != 0 {
			t.Fatalf("check: %s %+v", rep, rep.TornBlobs)
		}
		if n := promtest.ToFloat64(m.StoreBlobTorn); n != 0 {
			t.Fatalf("check repaired %v", n)
		}

		// The restore read: only the whole transaction's rows, a page of
		// two filled from past the torn rows (a short page ends a restore).
		utxos, err := s.FindUTXOsForTopic(ctx, "tm_a", 0, 2, true)
		if err != nil {
			t.Fatalf("a torn blob failed the read: %v", err)
		}
		if len(utxos) != 2 || utxos[0].Outpoint.Txid != *whole.TxID() || utxos[0].Beef == nil {
			t.Fatalf("utxos: %+v", utxos)
		}
		if n := promtest.ToFloat64(m.StoreBlobTorn); n != 2 {
			t.Fatalf("torn counted %v, want 2 (the page stops at the whole one)", n)
		}
		if utxos, err := s.FindUTXOsForTopic(ctx, "tm_a", 0, 0, true); err != nil || len(utxos) != 2 {
			t.Fatalf("utxos: %d %v", len(utxos), err)
		}
		if n := promtest.ToFloat64(m.StoreBlobTorn); n != 3 {
			t.Fatalf("torn counted %v, want 3", n)
		}
		for _, tx := range []*transaction.Transaction{empty, garbage} {
			if recs, err := s.Index.ByTxid(ctx, *tx.TxID()); err != nil || len(recs) != 0 {
				t.Fatalf("rows of a torn blob left: %v %v", recs, err)
			}
			if applied(t, s, "tm_a", tx) {
				t.Fatal("applied record of a torn blob left")
			}
			if meta, err := s.Index.Tx(ctx, *tx.TxID()); err != nil || meta != nil {
				t.Fatalf("meta of a torn blob left: %+v %v", meta, err)
			}
			if _, err := os.Stat(blobPath(s, tx)); !os.IsNotExist(err) {
				t.Fatalf("torn file left in place: %v", err)
			}
		}
		// The spent row stays, without its blob; the unspent one went.
		if recs, err := s.Index.ByTxid(ctx, *half.TxID()); err != nil || len(recs) != 1 || !recs[0].Spent {
			t.Fatalf("half-spent rows: %+v %v", recs, err)
		}
		if meta, err := s.Index.Tx(ctx, *half.TxID()); err != nil || meta == nil || meta.Blob {
			t.Fatalf("half-spent meta: %+v %v", meta, err)
		}
		if o, err := s.FindOutput(ctx, op(half, 0), nil, nil, true); err != nil || o == nil || o.Beef != nil || !o.Spent {
			t.Fatalf("spent row of a torn blob: %+v %v", o, err)
		}
		set, err := filepath.Glob(filepath.Join(dir, "blobs", tornDir, "*.torn"))
		if err != nil || len(set) != 3 {
			t.Fatalf("set aside: %v %v", set, err)
		}

		// The GASP cursor starts over once, then moves on as written.
		if c, err := s.GetLastInteraction(ctx, peer, "tm_a"); err != nil || c != 0 {
			t.Fatalf("cursor after a torn blob: %v %v", c, err)
		}
		if err := s.UpdateLastInteraction(ctx, peer, "tm_a", 77); err != nil {
			t.Fatal(err)
		}
		if c, err := s.GetLastInteraction(ctx, peer, "tm_a"); err != nil || c != 77 {
			t.Fatalf("cursor after the pull started over: %v %v", c, err)
		}

		// Admitted again: stored and served whole.
		for _, tx := range []*transaction.Transaction{empty, garbage, half} {
			if applied(t, s, "tm_a", tx) {
				t.Fatal("still a duplicate")
			}
			admit(t, s, "tm_a", tx)
			o, err := s.FindOutput(ctx, op(tx, 1), nil, nil, true)
			if err != nil || o == nil || o.Spent || o.Beef == nil || o.Beef.FindTransactionByHash(tx.TxID()) == nil {
				t.Fatalf("admitted again: %+v %v", o, err)
			}
		}
		if o, err := s.FindOutput(ctx, op(half, 0), nil, nil, false); err != nil || o == nil || !o.Spent {
			t.Fatalf("a spent row admitted again turned unspent: %+v %v", o, err)
		}
		if rep, err := s.Check(ctx); err != nil || !rep.OK() {
			t.Fatalf("check after: %s %v", rep, err)
		}
	})
}

// TestCheckRepair: store check reports a torn blob apart from an absent
// one, and RepairBlobs (store check -repair) repairs both.
func TestCheckRepair(t *testing.T) {
	forEach(t, func(t *testing.T, backend string) {
		ctx := t.Context()
		s := open(t, backend, t.TempDir())
		f := testutil.NewFixture(t, 0x5b)
		torn, gone, whole := f.Spend(t, 0), f.Spend(t, 1), f.Spend(t, 2)
		for _, tx := range []*transaction.Transaction{torn, gone, whole} {
			admit(t, s, "tm_a", tx)
		}
		if err := os.WriteFile(blobPath(s, torn), []byte{1, 2, 3}, 0o640); err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(blobPath(s, gone)); err != nil {
			t.Fatal(err)
		}
		rep, err := s.Check(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if rep.OK() || len(rep.TornBlobs) != 1 || rep.TornBlobs[0].Txid != *torn.TxID() ||
			len(rep.MissingBlobs) != 1 || rep.MissingBlobs[0] != *gone.TxID() {
			t.Fatalf("check: %s %+v %v", rep, rep.TornBlobs, rep.MissingBlobs)
		}
		done, err := s.RepairBlobs(ctx, append(rep.Repairable(), *whole.TxID()), true)
		if err != nil || len(done) != 2 {
			t.Fatalf("repair: %+v %v", done, err)
		}
		if done[0].Rows != 2 || !done[0].Meta || done[0].Quarantined == "" || done[1].Why != "absent" || done[1].Quarantined != "" {
			t.Fatalf("repair: %+v", done)
		}
		if rep, err := s.Check(ctx); err != nil || !rep.OK() || rep.Transactions != 1 || rep.Outputs != 2 {
			t.Fatalf("check after repair: %s %v", rep, err)
		}
		// A second repair finds nothing to do.
		if again, err := s.RepairBlobs(ctx, rep.Repairable(), true); err != nil || len(again) != 0 {
			t.Fatalf("repair again: %+v %v", again, err)
		}
	})
}

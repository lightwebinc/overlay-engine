package store

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/bsv-blockchain/go-overlay-services/pkg/core/engine"
	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/overlay"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/overlay-engine/internal/testutil"
)

const genesis = "0f9188f13cb7b2c71f2a335e3a4fc328bf5beb436012afca590b1a11466e2206"

var backends = []string{"pebble", "sqlite"}

// urls returns index and blob URLs under dir for a backend.
func urls(backend, dir string) (index, blobs string) {
	switch backend {
	case "pebble":
		return "pebble://" + filepath.Join(dir, "index"), "file://" + filepath.Join(dir, "blobs")
	case "sqlite":
		return "sqlite://" + filepath.Join(dir, "index.db"), "file://" + filepath.Join(dir, "blobs")
	}
	panic(backend)
}

func open(t *testing.T, backend, dir string) *Store {
	t.Helper()
	idx, blobs := urls(backend, dir)
	s, err := Open(t.Context(), Config{IndexURL: idx, BlobsURL: blobs, Network: "all", Genesis: genesis, CacheMB: 16})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func beefOf(t *testing.T, tx *transaction.Transaction) *transaction.Beef {
	t.Helper()
	b, _, _, err := transaction.ParseBeef(testutil.BEEF(t, tx))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func op(tx *transaction.Transaction, i uint32) *transaction.Outpoint {
	return &transaction.Outpoint{Txid: *tx.TxID(), Index: i}
}

func forEach(t *testing.T, fn func(t *testing.T, backend string)) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) { fn(t, b) })
	}
}

// TestConformance is the Storage contract, per backend.
func TestConformance(t *testing.T) {
	forEach(t, func(t *testing.T, backend string) {
		ctx := t.Context()
		dir := t.TempDir()
		s := open(t, backend, dir)
		f := testutil.NewFixture(t, 0x11)
		a, b, c := f.Spend(t, 0), f.Spend(t, 1), f.Spend(t, 2)
		for _, tx := range []*transaction.Transaction{a, b, c} {
			if err := s.InsertOutputs(ctx, "tm_a", tx.TxID(), []uint32{0, 1}, nil, beefOf(t, tx), nil); err != nil {
				t.Fatal(err)
			}
			if err := s.InsertAppliedTransaction(ctx, &overlay.AppliedTransaction{Txid: tx.TxID(), Topic: "tm_a"}); err != nil {
				t.Fatal(err)
			}
		}

		// Point reads, with and without the topic, with BEEF.
		o, err := s.FindOutput(ctx, op(a, 1), nil, nil, true)
		if err != nil || o == nil || o.Topic != "tm_a" || o.Spent || o.Beef == nil || o.Score == 0 {
			t.Fatalf("FindOutput: %+v %v", o, err)
		}
		if got := o.Beef.FindTransactionByHash(a.TxID()); got == nil {
			t.Fatal("BEEF does not carry the transaction")
		}
		topic := "tm_a"
		if o, err := s.FindOutput(ctx, op(a, 1), &topic, nil, false); err != nil || o == nil || o.Beef != nil {
			t.Fatalf("FindOutput topic, no BEEF: %+v %v", o, err)
		}
		other := "tm_b"
		if o, err := s.FindOutput(ctx, op(a, 1), &other, nil, false); err != nil || o != nil {
			t.Fatalf("FindOutput other topic: %+v %v", o, err)
		}
		if o, err := s.FindOutput(ctx, op(a, 7), nil, nil, false); err != nil || o != nil {
			t.Fatalf("FindOutput absent vout: %+v %v", o, err)
		}
		outs, err := s.FindOutputs(ctx, []*transaction.Outpoint{op(a, 0), op(a, 9), op(b, 1)}, "tm_a", nil, false)
		if err != nil || len(outs) != 3 || outs[0] == nil || outs[1] != nil || outs[2] == nil {
			t.Fatalf("FindOutputs slot alignment: %v %v", outs, err)
		}
		if outs, err := s.FindOutputsForTransaction(ctx, b.TxID(), true); err != nil || len(outs) != 2 || outs[0].Beef == nil {
			t.Fatalf("FindOutputsForTransaction: %v %v", outs, err)
		}

		// Ordered scan: insertion order, since is inclusive, limit honoured.
		utxos, err := s.FindUTXOsForTopic(ctx, "tm_a", 0, 0, false)
		if err != nil || len(utxos) != 6 {
			t.Fatalf("UTXOs: %d %v", len(utxos), err)
		}
		for i := 1; i < len(utxos); i++ {
			if utxos[i].Score <= utxos[i-1].Score {
				t.Fatalf("scores not ascending at %d", i)
			}
		}
		if !utxos[0].Outpoint.Txid.Equal(*a.TxID()) || !utxos[5].Outpoint.Txid.Equal(*c.TxID()) {
			t.Fatal("scan is not in admission order")
		}
		if page, err := s.FindUTXOsForTopic(ctx, "tm_a", utxos[2].Score, 2, false); err != nil || len(page) != 2 || page[0].Score != utxos[2].Score {
			t.Fatalf("since/limit page: %v %v", page, err)
		}

		// A second insert of a row leaves the first (score unchanged).
		if err := s.InsertOutputs(ctx, "tm_a", a.TxID(), []uint32{0, 1}, nil, beefOf(t, a), nil); err != nil {
			t.Fatal(err)
		}
		if again, err := s.FindOutput(ctx, op(a, 1), nil, nil, false); err != nil || again.Score != o.Score {
			t.Fatalf("duplicate insert changed the row: %v %v", again, err)
		}

		// Applied markers and interactions.
		if ok, err := s.DoesAppliedTransactionExist(ctx, &overlay.AppliedTransaction{Txid: a.TxID(), Topic: "tm_a"}); err != nil || !ok {
			t.Fatalf("applied: %v %v", ok, err)
		}
		if ok, err := s.DoesAppliedTransactionExist(ctx, &overlay.AppliedTransaction{Txid: a.TxID(), Topic: "tm_b"}); err != nil || ok {
			t.Fatalf("applied other topic: %v %v", ok, err)
		}
		// Forgotten, then recorded again: a dropped object offered again.
		if err := s.DeleteAppliedTransaction(ctx, a.TxID(), "tm_a"); err != nil {
			t.Fatal(err)
		}
		if ok, err := s.DoesAppliedTransactionExist(ctx, &overlay.AppliedTransaction{Txid: a.TxID(), Topic: "tm_a"}); err != nil || ok {
			t.Fatalf("applied after delete: %v %v", ok, err)
		}
		if err := s.DeleteAppliedTransaction(ctx, a.TxID(), "tm_a"); err != nil {
			t.Fatalf("deleting an absent record: %v", err)
		}
		if err := s.InsertAppliedTransaction(ctx, &overlay.AppliedTransaction{Txid: a.TxID(), Topic: "tm_a"}); err != nil {
			t.Fatal(err)
		}
		if err := s.UpdateLastInteraction(ctx, "peer-1", "tm_a", 42.5); err != nil {
			t.Fatal(err)
		}
		if v, err := s.GetLastInteraction(ctx, "peer-1", "tm_a"); err != nil || v != 42.5 {
			t.Fatalf("interaction: %v %v", v, err)
		}
		if v, err := s.GetLastInteraction(ctx, "peer-2", "tm_a"); err != nil || v != 0 {
			t.Fatalf("absent interaction: %v %v", v, err)
		}

		// Spend: a spends nothing of ours; d spends a.0 and b.0 (retained).
		d := f.Spend(t, 3)
		if err := s.MarkUTXOsAsSpent(ctx, []*transaction.Outpoint{op(a, 0), op(b, 0)}, "tm_a", d.TxID()); err != nil {
			t.Fatal(err)
		}
		if err := s.InsertOutputs(ctx, "tm_a", d.TxID(), []uint32{0}, []*transaction.Outpoint{op(a, 0), op(b, 0)}, beefOf(t, d), []*chainhash.Hash{a.TxID()}); err != nil {
			t.Fatal(err)
		}
		if err := s.UpdateConsumedBy(ctx, op(a, 0), "tm_a", []*transaction.Outpoint{op(d, 0)}); err != nil {
			t.Fatal(err)
		}
		spentA, err := s.FindOutput(ctx, op(a, 0), nil, nil, false)
		if err != nil || !spentA.Spent || len(spentA.ConsumedBy) != 1 || !spentA.ConsumedBy[0].Equal(op(d, 0)) {
			t.Fatalf("spent row: %+v %v", spentA, err)
		}
		unspent := false
		if o, err := s.FindOutput(ctx, op(a, 0), nil, &unspent, false); err != nil || o != nil {
			t.Fatalf("spent filter: %v %v", o, err)
		}
		if utxos, err := s.FindUTXOsForTopic(ctx, "tm_a", 0, 0, false); err != nil || len(utxos) != 5 {
			t.Fatalf("UTXOs after spend: %d %v", len(utxos), err)
		}
		dRow, err := s.FindOutput(ctx, op(d, 0), nil, nil, true)
		if err != nil || len(dRow.OutputsConsumed) != 2 || len(dRow.AncillaryTxids) != 1 {
			t.Fatalf("consumed/ancillary: %+v %v", dRow, err)
		}
		if err := s.LoadAncillaryBeef(ctx, dRow); err != nil || dRow.Beef.FindTransactionByHash(a.TxID()) == nil {
			t.Fatalf("ancillary merge: %v", err)
		}
		// Retention candidates: a is half spent; spend a.1 and it is one.
		if m, _ := s.Index.Tx(ctx, *a.TxID()); m == nil || m.AllSpent {
			t.Fatalf("a should not be all spent: %+v", m)
		}
		if err := s.MarkUTXOsAsSpent(ctx, []*transaction.Outpoint{op(a, 1)}, "tm_a", d.TxID()); err != nil {
			t.Fatal(err)
		}
		if m, _ := s.Index.Tx(ctx, *a.TxID()); m == nil || !m.AllSpent || !m.Blob {
			t.Fatalf("a should be all spent: %+v", m)
		}

		// Delete.
		if err := s.DeleteOutput(ctx, op(c, 1), "tm_a"); err != nil {
			t.Fatal(err)
		}
		if o, err := s.FindOutput(ctx, op(c, 1), nil, nil, false); err != nil || o != nil {
			t.Fatalf("deleted row answered: %v %v", o, err)
		}

		// Second topic: the same transaction's row is independent.
		if err := s.InsertOutputs(ctx, "tm_b", c.TxID(), []uint32{0}, nil, beefOf(t, c), nil); err != nil {
			t.Fatal(err)
		}
		if outs, err := s.FindOutputsForTransaction(ctx, c.TxID(), false); err != nil || len(outs) != 2 {
			t.Fatalf("two topics: %d %v", len(outs), err)
		}

		// Stats and check.
		st, err := s.Index.Stats(ctx)
		if err != nil || st.Topics["tm_a"].Outputs != 6 || st.Topics["tm_a"].Unspent != 3 || st.Topics["tm_b"].Outputs != 1 ||
			st.Transactions != 4 || st.WithBlob != 4 || st.Candidates != 1 || st.Applied != 3 {
			t.Fatalf("stats: %+v %v", st, err)
		}
		rep, err := s.Check(ctx)
		if err != nil || !rep.OK() || rep.Blobs != 4 {
			t.Fatalf("check: %s %v", rep, err)
		}

		// Reopen: everything persists; another genesis is refused.
		_ = s.Close()
		s = open(t, backend, dir)
		if utxos, err := s.FindUTXOsForTopic(ctx, "tm_a", 0, 0, true); err != nil || len(utxos) != 3 || utxos[0].Beef == nil {
			t.Fatalf("after reopen: %d %v", len(utxos), err)
		}
		if ok, err := s.DoesAppliedTransactionExist(ctx, &overlay.AppliedTransaction{Txid: a.TxID(), Topic: "tm_a"}); err != nil || !ok {
			t.Fatalf("applied after reopen: %v %v", ok, err)
		}
		_ = s.Close()
		idx, blobs := urls(backend, dir)
		if _, err := Open(ctx, Config{IndexURL: idx, BlobsURL: blobs, Network: "all", Genesis: "00" + genesis[2:]}); !errors.Is(err, ErrScope) {
			t.Fatalf("other genesis opened: %v", err)
		}
	})
}

// TestMerkle: proofs at insert and by UpdateTransactionBEEF, block
// coordinates, and reconciliation against the header's root.
func TestMerkle(t *testing.T) {
	forEach(t, func(t *testing.T, backend string) {
		ctx := t.Context()
		s := open(t, backend, t.TempDir())
		f := testutil.NewFixture(t, 0x12)
		// The source is mined (its BEEF carries a proof): coordinates and
		// root are stored at insert.
		if err := s.InsertOutputs(ctx, "tm_a", f.Src.TxID(), []uint32{0}, nil, beefOf(t, f.Src), nil); err != nil {
			t.Fatal(err)
		}
		o, err := s.FindOutput(ctx, op(f.Src, 0), nil, nil, false)
		if err != nil || o.BlockHeight != testutil.SourceHeight || o.MerkleRoot == nil || !o.MerkleRoot.Equal(f.Root()) || o.MerkleState != engine.MerkleStateUnmined {
			t.Fatalf("proof at insert: %+v %v", o, err)
		}
		root := f.Root()
		if err := s.ReconcileMerkleRoot(ctx, "tm_a", testutil.SourceHeight, &root); err != nil {
			t.Fatal(err)
		}
		if ops, err := s.FindOutpointsByMerkleState(ctx, "tm_a", engine.MerkleStateValidated, 10); err != nil || len(ops) != 1 {
			t.Fatalf("validated: %v %v", ops, err)
		}
		if o, _ := s.FindOutput(ctx, op(f.Src, 0), nil, nil, false); o.MerkleState != engine.MerkleStateValidated {
			t.Fatalf("state %s", o.MerkleState)
		}
		// A reorg: the header's root changes.
		other := chainhash.Hash{9, 9}
		if err := s.ReconcileMerkleRoot(ctx, "tm_a", testutil.SourceHeight, &other); err != nil {
			t.Fatal(err)
		}
		if ops, err := s.FindOutpointsByMerkleState(ctx, "tm_a", engine.MerkleStateInvalidated, 10); err != nil || len(ops) != 1 {
			t.Fatalf("invalidated: %v %v", ops, err)
		}
		if ops, _ := s.FindOutpointsByMerkleState(ctx, "tm_a", engine.MerkleStateValidated, 10); len(ops) != 0 {
			t.Fatalf("still validated: %v", ops)
		}
		if err := s.ReconcileMerkleRoot(ctx, "tm_a", 7, &root); err != nil {
			t.Fatal(err) // no rows at that height: nothing happens
		}

		// An unmined spend admitted, then proven: UpdateTransactionBEEF
		// stores the new root and coordinates on its rows.
		sp := f.Spend(t, 1)
		if err := s.InsertOutputs(ctx, "tm_a", sp.TxID(), []uint32{0, 1}, nil, beefOf(t, sp), nil); err != nil {
			t.Fatal(err)
		}
		if o, _ := s.FindOutput(ctx, op(sp, 0), nil, nil, false); o.MerkleRoot != nil || o.BlockHeight != 0 {
			t.Fatalf("unmined row carries a proof: %+v", o)
		}
		mp, err := transaction.NewMerklePathFromCoinbaseTxid(sp.TxID(), 150)
		if err != nil {
			t.Fatal(err)
		}
		sp.MerklePath = mp
		if err := s.UpdateTransactionBEEF(ctx, sp.TxID(), beefOf(t, sp)); err != nil {
			t.Fatal(err)
		}
		if err := s.UpdateOutputBlockHeight(ctx, op(sp, 1), "tm_a", 150, 0); err != nil {
			t.Fatal(err)
		}
		for _, i := range []uint32{0, 1} {
			o, _ := s.FindOutput(ctx, op(sp, i), nil, nil, true)
			if o.BlockHeight != 150 || o.MerkleRoot == nil || !o.MerkleRoot.Equal(*sp.TxID()) {
				t.Fatalf("proven row %d: %+v", i, o)
			}
			if o.Beef.FindTransactionByHash(sp.TxID()).MerklePath == nil {
				t.Fatalf("stored BEEF %d lacks the proof", i)
			}
		}
		spRoot := *sp.TxID()
		if err := s.ReconcileMerkleRoot(ctx, "tm_a", 150, &spRoot); err != nil {
			t.Fatal(err)
		}
		if ops, _ := s.FindOutpointsByMerkleState(ctx, "tm_a", engine.MerkleStateValidated, 10); len(ops) != 2 {
			t.Fatalf("validated after proof: %v", ops)
		}
	})
}

// TestRetention: blobs of spent-and-proven transactions deep enough below
// the tip are unlinked; rows stay; the unproven and the unspent are kept.
func TestRetention(t *testing.T) {
	forEach(t, func(t *testing.T, backend string) {
		ctx := t.Context()
		s := open(t, backend, t.TempDir())
		f := testutil.NewFixture(t, 0x13)
		proven := func(tx *transaction.Transaction, height uint32) {
			mp, err := transaction.NewMerklePathFromCoinbaseTxid(tx.TxID(), height)
			if err != nil {
				t.Fatal(err)
			}
			tx.MerklePath = mp
		}
		spentProven, spentUnproven, unspentProven := f.Spend(t, 0), f.Spend(t, 1), f.Spend(t, 2)
		proven(spentProven, 100)
		proven(unspentProven, 100)
		for _, tx := range []*transaction.Transaction{spentProven, spentUnproven, unspentProven} {
			if err := s.InsertOutputs(ctx, "tm_a", tx.TxID(), []uint32{0, 1}, nil, beefOf(t, tx), nil); err != nil {
				t.Fatal(err)
			}
		}
		spender := f.Spend(t, 3)
		for _, tx := range []*transaction.Transaction{spentProven, spentUnproven} {
			if err := s.MarkUTXOsAsSpent(ctx, []*transaction.Outpoint{op(tx, 0), op(tx, 1)}, "tm_a", spender.TxID()); err != nil {
				t.Fatal(err)
			}
		}
		root := *spentProven.TxID()
		if err := s.ReconcileMerkleRoot(ctx, "tm_a", 100, &root); err != nil {
			t.Fatal(err)
		}
		// Not deep enough: tip 200, N 150 -> max height 50.
		res, err := s.Retention(ctx, 200, 150)
		if err != nil || res.Unlinked != 0 || res.Candidates != 2 {
			t.Fatalf("shallow: %+v %v", res, err)
		}
		res, err = s.Retention(ctx, 300, 150)
		if err != nil || res.Unlinked != 1 || res.Bytes == 0 {
			t.Fatalf("retention: %+v %v", res, err)
		}
		if ok, _ := s.Blobs.Has(ctx, *spentProven.TxID()); ok {
			t.Fatal("blob still held")
		}
		for _, tx := range []*transaction.Transaction{spentUnproven, unspentProven} {
			if ok, _ := s.Blobs.Has(ctx, *tx.TxID()); !ok {
				t.Fatalf("blob of %s unlinked", tx.TxID())
			}
		}
		o, err := s.FindOutput(ctx, op(spentProven, 0), nil, nil, true)
		if err != nil || o == nil || !o.Spent || o.Beef != nil || o.MerkleState != engine.MerkleStateValidated {
			t.Fatalf("row after retention: %+v %v", o, err)
		}
		if m, _ := s.Index.Tx(ctx, *spentProven.TxID()); m.Blob {
			t.Fatal("tx row still claims a blob")
		}
		if res, err := s.Retention(ctx, 300, 150); err != nil || res.Unlinked != 0 {
			t.Fatalf("second pass: %+v %v", res, err)
		}
		// Rows the engine removes (spent, not retained): the unproven one is
		// dated by the tip the store had seen when its last row went.
		s.SeenHeight(ctx, 320)
		for _, i := range []uint32{0, 1} {
			if err := s.DeleteOutput(ctx, op(spentUnproven, i), "tm_a"); err != nil {
				t.Fatal(err)
			}
		}
		if m, _ := s.Index.Tx(ctx, *spentUnproven.TxID()); m == nil || !m.AllSpent || m.ProvenHeight != 0 || m.DeletedHeight != 320 {
			t.Fatalf("meta after removal: %+v", m)
		}
		if res, err := s.Retention(ctx, 400, 150); err != nil || res.Unlinked != 0 {
			t.Fatalf("removed at 320, max 250: %+v %v", res, err)
		}
		if res, err := s.Retention(ctx, 500, 150); err != nil || res.Unlinked != 1 {
			t.Fatalf("removed at 320, max 350: %+v %v", res, err)
		}
		if ok, _ := s.Blobs.Has(ctx, *spentUnproven.TxID()); ok {
			t.Fatal("removed rows' blob still held")
		}
		if ok, _ := s.Blobs.Has(ctx, *unspentProven.TxID()); !ok {
			t.Fatal("the unspent one went")
		}
		rep, err := s.Check(ctx)
		if err != nil || !rep.OK() {
			t.Fatalf("check after retention: %s %v", rep, err)
		}
	})
}

// TestCheckpointRestore: a checkpoint opens as a store and answers the same.
func TestCheckpointRestore(t *testing.T) {
	forEach(t, func(t *testing.T, backend string) {
		ctx := t.Context()
		s := open(t, backend, t.TempDir())
		f := testutil.NewFixture(t, 0x14)
		a, b := f.Spend(t, 0), f.Spend(t, 1)
		for _, tx := range []*transaction.Transaction{a, b} {
			if err := s.InsertOutputs(ctx, "tm_a", tx.TxID(), []uint32{0}, nil, beefOf(t, tx), nil); err != nil {
				t.Fatal(err)
			}
		}
		dir := filepath.Join(t.TempDir(), "ckpt")
		if _, err := s.Checkpoint(ctx, dir, CheckpointOptions{Blobs: true}); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Checkpoint(ctx, dir, CheckpointOptions{Blobs: true}); err == nil {
			t.Fatal("checkpoint over an existing directory")
		}
		// Writes after the checkpoint are not in it.
		if err := s.InsertOutputs(ctx, "tm_a", f.Src.TxID(), []uint32{0}, nil, beefOf(t, f.Src), nil); err != nil {
			t.Fatal(err)
		}
		index := "pebble://" + filepath.Join(dir, "index")
		if backend == "sqlite" {
			index = "sqlite://" + filepath.Join(dir, "index", "index.db")
		}
		r, err := Open(ctx, Config{IndexURL: index, BlobsURL: "file://" + filepath.Join(dir, "blobs"), Network: "all", Genesis: genesis})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = r.Close() }()
		utxos, err := r.FindUTXOsForTopic(ctx, "tm_a", 0, 0, true)
		if err != nil || len(utxos) != 2 || utxos[0].Beef == nil || utxos[1].Beef == nil {
			t.Fatalf("restored: %d %v", len(utxos), err)
		}
		rep, err := r.Check(ctx)
		if err != nil || !rep.OK() || rep.Blobs != 2 {
			t.Fatalf("restored check: %s %v", rep, err)
		}
		if entries, _ := os.ReadDir(filepath.Join(dir, "blobs")); len(entries) == 0 {
			t.Fatal("no blob snapshot")
		}
	})
}

// TestLocked: a second process-equivalent open of a Pebble index is refused
// with ErrLocked.
func TestLocked(t *testing.T) {
	dir := t.TempDir()
	open(t, "pebble", dir)
	idx, blobs := urls("pebble", dir)
	if _, err := Open(context.Background(), Config{IndexURL: idx, BlobsURL: blobs}); !errors.Is(err, ErrLocked) {
		t.Fatalf("second open: %v", err)
	}
}

// TestURLs: the factory's parsing.
func TestURLs(t *testing.T) {
	for raw, want := range map[string][2]string{
		"pebble:///scratch/overlay-engine/index": {"pebble", "/scratch/overlay-engine/index"},
		"sqlite:///tmp/x/index.db":               {"sqlite", "/tmp/x/index.db"},
		"file:///scratch/overlay-engine/blobs":   {"file", "/scratch/overlay-engine/blobs"},
		"file://rel/blobs":                       {"file", "rel/blobs"},
	} {
		scheme, path, err := parseURL(raw)
		if err != nil || scheme != want[0] || path != want[1] {
			t.Errorf("%s: %s %s %v", raw, scheme, path, err)
		}
	}
	for _, bad := range []string{"", "/no/scheme", "pebble://", "mongodb://x/y"} {
		if _, err := OpenIndex(context.Background(), bad, Config{}); err == nil {
			t.Errorf("%q opened", bad)
		}
	}
	if _, err := OpenBlobs("s3://bucket/x", Config{}); err == nil {
		t.Error("s3 opened")
	}
}

func TestEncoding(t *testing.T) {
	h := chainhash.Hash{1, 2, 3}
	r := &Record{Topic: "t", Outpoint: transaction.Outpoint{Txid: h, Index: 7}, Spent: true, SpendTxid: &h, Score: 12345,
		BlockHeight: 9, BlockIdx: 3, MerkleRoot: &h, MerkleState: 2,
		OutputsConsumed: []transaction.Outpoint{{Txid: h, Index: 1}}, ConsumedBy: []transaction.Outpoint{{Txid: h, Index: 2}, {Txid: h, Index: 3}},
		AncillaryTxids: []chainhash.Hash{h}}
	var got Record
	if err := decodeRecord(encodeRecord(r), &got); err != nil {
		t.Fatal(err)
	}
	if got.Score != 12345 || !got.Spent || !got.SpendTxid.Equal(h) || got.BlockHeight != 9 || got.BlockIdx != 3 || got.MerkleState != 2 ||
		!got.MerkleRoot.Equal(h) || len(got.OutputsConsumed) != 1 || len(got.ConsumedBy) != 2 || got.ConsumedBy[1].Index != 3 || len(got.AncillaryTxids) != 1 {
		t.Fatalf("%+v", got)
	}
	if err := decodeRecord([]byte{1, 2}, &got); err == nil {
		t.Fatal("short value decoded")
	}
}

// TestDropTopic forgets one topic's rows, spent or not, and its applied
// records, and leaves every other topic and the transactions alone.
func TestDropTopic(t *testing.T) {
	forEach(t, func(t *testing.T, backend string) {
		ctx := t.Context()
		s := open(t, backend, t.TempDir())
		f := testutil.NewFixture(t, 0x22)
		a, b := f.Spend(t, 0), f.Spend(t, 1)
		for _, topic := range []string{"tm_a", "tm_b"} {
			for _, tx := range []*transaction.Transaction{a, b} {
				if err := s.InsertOutputs(ctx, topic, tx.TxID(), []uint32{0, 1}, nil, beefOf(t, tx), nil); err != nil {
					t.Fatal(err)
				}
				if err := s.InsertAppliedTransaction(ctx, &overlay.AppliedTransaction{Txid: tx.TxID(), Topic: topic}); err != nil {
					t.Fatal(err)
				}
			}
		}
		// An applied record with no row (a manager that admitted nothing).
		c := f.Spend(t, 2)
		if err := s.InsertAppliedTransaction(ctx, &overlay.AppliedTransaction{Txid: c.TxID(), Topic: "tm_a"}); err != nil {
			t.Fatal(err)
		}
		if err := s.MarkUTXOsAsSpent(ctx, []*transaction.Outpoint{op(a, 0)}, "tm_a", b.TxID()); err != nil {
			t.Fatal(err)
		}
		if got, err := s.Index.Applied(ctx, "tm_a"); err != nil || len(got) != 3 {
			t.Fatalf("applied: %v %v", got, err)
		}
		rows, applied, err := s.DropTopic(ctx, "tm_a")
		if err != nil || rows != 4 || applied != 3 {
			t.Fatalf("drop: %d rows, %d applied, %v", rows, applied, err)
		}
		topic := "tm_a"
		for _, tx := range []*transaction.Transaction{a, b, c} {
			if o, err := s.FindOutput(ctx, op(tx, 0), &topic, nil, false); err != nil || o != nil {
				t.Fatalf("a row stayed: %v %v", o, err)
			}
			if ok, err := s.DoesAppliedTransactionExist(ctx, &overlay.AppliedTransaction{Txid: tx.TxID(), Topic: "tm_a"}); err != nil || ok {
				t.Fatalf("an applied record stayed: %v", err)
			}
		}
		other := "tm_b"
		for _, tx := range []*transaction.Transaction{a, b} {
			if o, err := s.FindOutput(ctx, op(tx, 1), &other, nil, true); err != nil || o == nil || o.Beef == nil {
				t.Fatalf("another topic's row: %v %v", o, err)
			}
			if ok, err := s.DoesAppliedTransactionExist(ctx, &overlay.AppliedTransaction{Txid: tx.TxID(), Topic: "tm_b"}); err != nil || !ok {
				t.Fatalf("another topic's applied record: %v", err)
			}
		}
		if rows, applied, err := s.DropTopic(ctx, "tm_a"); err != nil || rows != 0 || applied != 0 {
			t.Fatalf("a second drop: %d %d %v", rows, applied, err)
		}
	})
}

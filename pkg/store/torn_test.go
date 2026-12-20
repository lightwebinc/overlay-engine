package store

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/overlay"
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

func rows(t *testing.T, s *Store, tx *transaction.Transaction) []*Record {
	t.Helper()
	recs, err := s.Index.ByTxid(t.Context(), *tx.TxID())
	if err != nil {
		t.Fatal(err)
	}
	return recs
}

func openM(t *testing.T, backend, dir string) (*Store, *metrics.Metrics) {
	t.Helper()
	idx, blobs := urls(backend, dir)
	m := metrics.New(nil)
	s, err := Open(t.Context(), Config{IndexURL: idx, BlobsURL: blobs, Network: "all", Genesis: genesis, CacheMB: 16, Metrics: m})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s, m
}

func torn(m *metrics.Metrics, reason, result string) float64 {
	return promtest.ToFloat64(m.StoreBlobTorn.WithLabelValues(reason, result))
}

func writeBlob(t *testing.T, path string, b []byte) {
	t.Helper()
	if err := os.WriteFile(path, b, 0o640); err != nil {
		t.Fatal(err)
	}
}

// TestTornBlob: torn blobs behind live rows. At runtime a read serves
// nothing of them and changes nothing (a list read leaves the rows out, a
// point read answers the row without BEEF, as for an absent blob, so a
// spend of it is recorded). At the start the clearly torn ones are repaired
// at EndStartup: their unspent rows removed, the applied records kept, the
// object let in again for exactly the outputs whose rows went (never one
// that was spent), the GASP cursors starting over once. A blob torn some
// other way is never repaired.
func TestTornBlob(t *testing.T) {
	forEach(t, func(t *testing.T, backend string) {
		ctx := t.Context()
		dir := t.TempDir()
		s, m := openM(t, backend, dir)
		f := testutil.NewFixture(t, 0x5a)
		g := testutil.NewFixture(t, 0x5d)
		empty, zeros, short, garbage, whole, mixed := f.Spend(t, 0), f.Spend(t, 1), f.Spend(t, 2), f.Spend(t, 3), g.Spend(t, 0), g.Spend(t, 1)
		all := []*transaction.Transaction{empty, zeros, short, garbage, whole, mixed}
		for _, tx := range all {
			admit(t, s, "tm_a", tx)
		}
		if err := s.MarkUTXOsAsSpent(ctx, []*transaction.Outpoint{op(mixed, 0)}, "tm_a", whole.TxID()); err != nil {
			t.Fatal(err)
		}
		const peer = "http://peer.example:8280"
		if err := s.UpdateLastInteraction(ctx, peer, "tm_a", 123); err != nil {
			t.Fatal(err)
		}
		size := func(tx *transaction.Transaction) int {
			b, err := os.ReadFile(blobPath(s, tx))
			if err != nil {
				t.Fatal(err)
			}
			return len(b)
		}
		writeBlob(t, blobPath(s, empty), nil)
		writeBlob(t, blobPath(s, zeros), make([]byte, size(zeros)))
		writeBlob(t, blobPath(s, short), []byte{1, 0, 0xbe, 0xef, 9})
		writeBlob(t, blobPath(s, garbage), append([]byte("not a beef, as long as one "), make([]byte, size(garbage))...))
		writeBlob(t, blobPath(s, mixed), nil)

		// Runtime: nothing served, nothing changed.
		utxos, err := s.FindUTXOsForTopic(ctx, "tm_a", 0, 2, true)
		if err != nil {
			t.Fatalf("a torn blob failed the read: %v", err)
		}
		if len(utxos) != 2 || utxos[0].Outpoint.Txid != *whole.TxID() || utxos[0].Beef == nil {
			t.Fatalf("utxos (a page of two filled past the torn rows): %+v", utxos)
		}
		o, err := s.FindOutput(ctx, op(empty, 0), nil, nil, true)
		if err != nil || o == nil || o.Beef != nil || o.Spent {
			t.Fatalf("point read of a torn blob: %+v %v", o, err)
		}
		if err := s.MarkUTXOsAsSpent(ctx, []*transaction.Outpoint{&o.Outpoint}, "tm_a", whole.TxID()); err != nil {
			t.Fatal(err)
		}
		if o, err := s.FindOutput(ctx, op(empty, 0), nil, nil, false); err != nil || o == nil || !o.Spent {
			t.Fatalf("a spend of a torn output was not recorded: %+v %v", o, err)
		}
		for _, tx := range all {
			if len(rows(t, s, tx)) != 2 || !applied(t, s, "tm_a", tx) {
				t.Fatal("a runtime read changed the index")
			}
		}
		if torn(m, TornEmpty, "skipped") == 0 || torn(m, TornUnparseable, "skipped") == 0 || torn(m, TornEmpty, "repaired") != 0 {
			t.Fatal("runtime reads not counted as skipped")
		}

		// The start: the restore's reads, then EndStartup.
		s.BeginStartup()
		if utxos, err := s.FindUTXOsForTopic(ctx, "tm_a", 0, 0, true); err != nil || len(utxos) != 2 {
			t.Fatalf("restore read: %d %v", len(utxos), err)
		}
		n, err := s.EndStartup(ctx)
		if err != nil || n != 4 {
			t.Fatalf("EndStartup: %d %v", n, err)
		}
		for reason, want := range map[string]float64{TornEmpty: 2, TornZeros: 1, TornShort: 1} {
			if got := torn(m, reason, "repaired"); got != want {
				t.Fatalf("%s repaired %v, want %v", reason, got, want)
			}
		}
		// The unspent rows went, the spent ones and every applied record
		// stayed; each topic lets the object in again for the outputs
		// whose rows went (empty.0 and mixed.0 are spent: never again).
		wantLive := map[*transaction.Transaction][]uint32{zeros: {0, 1}, short: {0, 1}, empty: {1}, mixed: {1}}
		for tx, live := range wantLive {
			for _, r := range rows(t, s, tx) {
				if !r.Spent {
					t.Fatalf("unspent row of a repaired blob left: %+v", r)
				}
			}
			if !applied(t, s, "tm_a", tx) {
				t.Fatal("an applied record was removed")
			}
			if meta, err := s.Index.Tx(ctx, *tx.TxID()); err != nil || meta == nil || meta.Blob {
				t.Fatalf("meta: %+v %v", meta, err)
			}
			got, ok := s.Readmit(*tx.TxID(), "tm_a")
			if !ok || fmt.Sprint(got) != fmt.Sprint(live) {
				t.Fatalf("readmit %v %v, want %v", got, ok, live)
			}
			if ok, err := s.DoesAppliedTransactionExist(ctx, &overlay.AppliedTransaction{Txid: tx.TxID(), Topic: "tm_a"}); err != nil || ok {
				t.Fatalf("a readmitted object answered applied: %v %v", ok, err)
			}
		}
		// The garbage blob is never repaired.
		if len(rows(t, s, garbage)) != 2 || !applied(t, s, "tm_a", garbage) {
			t.Fatal("an unparseable blob was repaired")
		}
		if _, err := os.Stat(blobPath(s, garbage)); err != nil {
			t.Fatal(err)
		}
		set, err := filepath.Glob(filepath.Join(dir, "blobs", tornDir, "*.torn"))
		if err != nil || len(set) != 4 {
			t.Fatalf("set aside: %v %v", set, err)
		}

		// The GASP cursor starts over once, then moves on as written.
		if c, err := s.GetLastInteraction(ctx, peer, "tm_a"); err != nil || c != 0 {
			t.Fatalf("cursor after a repair: %v %v", c, err)
		}
		if err := s.UpdateLastInteraction(ctx, peer, "tm_a", 77); err != nil {
			t.Fatal(err)
		}
		if c, err := s.GetLastInteraction(ctx, peer, "tm_a"); err != nil || c != 77 {
			t.Fatalf("cursor after the pull started over: %v %v", c, err)
		}

		// Admitted again: stored and served whole, applied again.
		for _, tx := range []*transaction.Transaction{zeros, short, empty} {
			admit(t, s, "tm_a", tx)
			if _, ok := s.Readmit(*tx.TxID(), "tm_a"); ok {
				t.Fatal("still readmitted once applied again")
			}
			o, err := s.FindOutput(ctx, op(tx, 1), nil, nil, true)
			if err != nil || o == nil || o.Spent || o.Beef == nil || o.Beef.FindTransactionByHash(tx.TxID()) == nil {
				t.Fatalf("admitted again: %+v %v", o, err)
			}
		}
		if o, err := s.FindOutput(ctx, op(empty, 0), nil, nil, false); err != nil || o == nil || !o.Spent {
			t.Fatalf("a spent row admitted again turned unspent: %+v %v", o, err)
		}
		if rep, err := s.Check(ctx); err != nil || len(rep.TornBlobs) != 1 || rep.TornBlobs[0].Repairable || len(rep.MissingBlobs) != 0 {
			t.Fatalf("check after: %s %v", rep, err)
		}
		// An engine stopped between the repair and mixed's return still
		// lets it in, for its live output only, after a restart.
		_ = s.Close()
		s, _ = openM(t, backend, dir)
		if got, ok := s.Readmit(*mixed.TxID(), "tm_a"); !ok || fmt.Sprint(got) != "[1]" {
			t.Fatalf("readmission lost in a restart: %v %v", got, ok)
		}
		if ok, err := s.DoesAppliedTransactionExist(ctx, &overlay.AppliedTransaction{Txid: mixed.TxID(), Topic: "tm_a"}); err != nil || ok {
			t.Fatalf("after a restart: %v %v", ok, err)
		}
		if err := s.InsertOutputs(ctx, "tm_a", mixed.TxID(), []uint32{1}, nil, beefOf(t, mixed), nil); err != nil {
			t.Fatal(err)
		}
		if err := s.InsertAppliedTransaction(ctx, &overlay.AppliedTransaction{Txid: mixed.TxID(), Topic: "tm_a"}); err != nil {
			t.Fatal(err)
		}
		if o, err := s.FindOutput(ctx, op(mixed, 1), nil, nil, true); err != nil || o == nil || o.Spent || o.Beef == nil {
			t.Fatalf("mixed.1 after a restart and its return: %+v %v", o, err)
		}
		_ = s.Close()
		s, _ = openM(t, backend, dir)
		if _, ok := s.Readmit(*mixed.TxID(), "tm_a"); ok {
			t.Fatal("readmission record kept once applied again")
		}
	})
}

// TestTornCursorMark: a pull records the mark it started over for, read
// when it began, so a repair during the pull starts the next one over.
func TestTornCursorMark(t *testing.T) {
	ctx := t.Context()
	s := open(t, "pebble", t.TempDir())
	const peer = "http://peer.example:8280"
	if err := s.Index.SetInteraction(ctx, tornMark, "tm_a", 10); err != nil {
		t.Fatal(err)
	}
	if c, _ := s.GetLastInteraction(ctx, peer, "tm_a"); c != 0 {
		t.Fatalf("not started over: %v", c)
	}
	if err := s.Index.SetInteraction(ctx, tornMark, "tm_a", 20); err != nil { // a repair meanwhile
		t.Fatal(err)
	}
	if err := s.UpdateLastInteraction(ctx, peer, "tm_a", 5); err != nil {
		t.Fatal(err)
	}
	if c, _ := s.GetLastInteraction(ctx, peer, "tm_a"); c != 0 {
		t.Fatalf("the mark set during the pull was taken as seen: %v", c)
	}
	if err := s.UpdateLastInteraction(ctx, peer, "tm_a", 6); err != nil {
		t.Fatal(err)
	}
	if c, _ := s.GetLastInteraction(ctx, peer, "tm_a"); c != 6 {
		t.Fatalf("cursor: %v", c)
	}
	// DropTopic clears the mark.
	if err := s.Index.SetInteraction(ctx, tornMark, "tm_a", 30); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.DropTopic(ctx, "tm_a"); err != nil {
		t.Fatal(err)
	}
	if c, _ := s.GetLastInteraction(ctx, peer, "tm_a"); c != 6 {
		t.Fatalf("mark kept after drop-topic: %v", c)
	}
}

// TestTornBreaker: more torn blobs than max(16, 1% of the rows read) stop
// the start and repair nothing.
func TestTornBreaker(t *testing.T) {
	ctx := t.Context()
	s, _ := openM(t, "pebble", t.TempDir())
	var txs []*transaction.Transaction
	for i := range 9 {
		f := testutil.NewFixture(t, byte(0x60+i))
		for v := range uint32(2) {
			tx := f.Spend(t, v)
			admit(t, s, "tm_a", tx)
			writeBlob(t, blobPath(s, tx), nil)
			txs = append(txs, tx)
		}
	}
	s.BeginStartup()
	if _, err := s.FindUTXOsForTopic(ctx, "tm_a", 0, 0, true); err != nil {
		t.Fatal(err)
	}
	if n, err := s.EndStartup(ctx); !errors.Is(err, ErrTornBreaker) || n != 0 {
		t.Fatalf("breaker: %d %v", n, err)
	}
	for _, tx := range txs {
		if len(rows(t, s, tx)) != 2 {
			t.Fatal("the breaker repaired")
		}
	}
}

// TestTornRepairCut: a repair cut short (a crash) after its readmission
// records, before or after the rows, is finished from them: the next start
// lets both objects in again.
func TestTornRepairCut(t *testing.T) {
	forEach(t, func(t *testing.T, backend string) {
		ctx := t.Context()
		dir := t.TempDir()
		s, _ := openM(t, backend, dir)
		f := testutil.NewFixture(t, 0x5c)
		a, b := f.Spend(t, 0), f.Spend(t, 1)
		admit(t, s, "tm_a", a)
		admit(t, s, "tm_a", b)
		writeBlob(t, blobPath(s, a), nil)
		writeBlob(t, blobPath(s, b), nil)
		cut := errors.New("crash")
		for _, c := range []struct {
			tx   *transaction.Transaction
			step string
		}{{a, "mark"}, {b, "rows"}} {
			repairStep = func(s string) error {
				if s == c.step {
					return cut
				}
				return nil
			}
			_, err := s.RepairBlobs(ctx, []chainhash.Hash{*c.tx.TxID()}, false)
			repairStep = nil
			if !errors.Is(err, cut) {
				t.Fatalf("cut at %s: %v", c.step, err)
			}
		}
		if !applied(t, s, "tm_a", a) || len(rows(t, s, a)) != 2 {
			t.Fatal("cut after the records: want the rows left")
		}
		if !applied(t, s, "tm_a", b) || len(rows(t, s, b)) != 0 {
			t.Fatal("cut after the rows: want the rows gone, the record kept")
		}
		_ = s.Close()

		s, _ = openM(t, backend, dir)
		s.BeginStartup()
		if _, err := s.FindUTXOsForTopic(ctx, "tm_a", 0, 0, true); err != nil {
			t.Fatal(err)
		}
		// a's rows are torn again: the repair is done from its record. b
		// has no row left to meet; its record lets it in.
		if n, err := s.EndStartup(ctx); err != nil || n != 1 {
			t.Fatalf("the next start: %d %v", n, err)
		}
		// Both are let in again, from the records the cut repairs wrote.
		for _, tx := range []*transaction.Transaction{a, b} {
			if got, ok := s.Readmit(*tx.TxID(), "tm_a"); !ok || fmt.Sprint(got) != "[0 1]" {
				t.Fatalf("readmit %v %v", got, ok)
			}
			admit(t, s, "tm_a", tx)
			if o, err := s.FindOutput(ctx, op(tx, 0), nil, nil, true); err != nil || o == nil || o.Beef == nil {
				t.Fatalf("admitted again: %+v %v", o, err)
			}
		}
		if rep, err := s.Check(ctx); err != nil || !rep.OK() {
			t.Fatalf("check: %s %v", rep, err)
		}
	})
}

// TestCheckRepair: store check reports torn blobs apart from absent ones,
// and RepairBlobs (store check -repair) repairs the clearly torn and the
// absent, never one torn some other way.
func TestCheckRepair(t *testing.T) {
	forEach(t, func(t *testing.T, backend string) {
		ctx := t.Context()
		s := open(t, backend, t.TempDir())
		f := testutil.NewFixture(t, 0x5b)
		zeros, gone, garbage, whole := f.Spend(t, 0), f.Spend(t, 1), f.Spend(t, 2), f.Spend(t, 3)
		for _, tx := range []*transaction.Transaction{zeros, gone, garbage, whole} {
			admit(t, s, "tm_a", tx)
		}
		writeBlob(t, blobPath(s, zeros), make([]byte, 40))
		writeBlob(t, blobPath(s, garbage), append([]byte{9}, make([]byte, 4095)...))
		if err := os.Remove(blobPath(s, gone)); err != nil {
			t.Fatal(err)
		}
		rep, err := s.Check(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if rep.OK() || len(rep.TornBlobs) != 2 || len(rep.MissingBlobs) != 1 || rep.MissingBlobs[0] != *gone.TxID() || len(rep.Repairable()) != 2 {
			t.Fatalf("check: %s %+v %v", rep, rep.TornBlobs, rep.MissingBlobs)
		}
		done, err := s.RepairBlobs(ctx, append(rep.Repairable(), *whole.TxID(), *garbage.TxID()), true)
		if err != nil || len(done) != 2 {
			t.Fatalf("repair: %+v %v", done, err)
		}
		if done[0].Reason != TornZeros || done[0].Rows != 2 || done[0].Meta || done[0].Quarantined == "" ||
			done[1].Reason != tornAbsent || done[1].Quarantined != "" || len(done[1].Topics) != 1 {
			t.Fatalf("repair: %+v", done)
		}
		rep, err = s.Check(ctx)
		if err != nil || len(rep.TornBlobs) != 1 || rep.TornBlobs[0].Txid != *garbage.TxID() || len(rep.MissingBlobs) != 0 || rep.Transactions != 4 {
			t.Fatalf("check after repair: %s %v", rep, err)
		}
		if again, err := s.RepairBlobs(ctx, rep.Repairable(), true); err != nil || len(again) != 0 {
			t.Fatalf("repair again: %+v %v", again, err)
		}
	})
}

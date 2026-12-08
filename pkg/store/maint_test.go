package store

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/overlay"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/cockroachdb/pebble/v2"
)

// mkTx is a distinct transaction with two outputs, mined (a coinbase-style
// path of its own), so its BEEF needs no ancestry: the store never
// verifies, and signing hundreds of spends would only slow the tests.
func mkTx(t testing.TB, seed string, i int) *transaction.Transaction {
	t.Helper()
	tx := transaction.NewTransaction()
	src := chainhash.DoubleHashH([]byte(fmt.Sprintf("%s-%d", seed, i)))
	tx.AddInput(&transaction.TransactionInput{SourceTXID: &src, UnlockingScript: &script.Script{}, SequenceNumber: transaction.DefaultSequenceNumber})
	lock := script.NewFromBytes([]byte{0x51})
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: 1000, LockingScript: lock})
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: 2000, LockingScript: lock})
	mp, err := transaction.NewMerklePathFromCoinbaseTxid(tx.TxID(), 100)
	if err != nil {
		t.Fatal(err)
	}
	tx.MerklePath = mp
	return tx
}

// admit inserts both outputs of tx in topic with an applied record.
func admit(t *testing.T, s *Store, topic string, tx *transaction.Transaction, ancillary ...*chainhash.Hash) {
	t.Helper()
	ctx := context.Background()
	if err := s.InsertOutputs(ctx, topic, tx.TxID(), []uint32{0, 1}, nil, beefOf(t, tx), ancillary); err != nil {
		t.Fatal(err)
	}
	if err := s.InsertAppliedTransaction(ctx, &overlay.AppliedTransaction{Txid: tx.TxID(), Topic: topic}); err != nil {
		t.Fatal(err)
	}
}

// legacyApplied makes an applied record look written before records kept a
// time.
func legacyApplied(t *testing.T, s *Store, txid chainhash.Hash, topic string) {
	t.Helper()
	switch idx := s.Index.(type) {
	case *pebbleIndex:
		if err := idx.db.Set(kA(txid, topic), nil, pebble.Sync); err != nil {
			t.Fatal(err)
		}
	case *sqliteIndex:
		if _, err := idx.db.Exec(`UPDATE applied_transactions SET at = 0 WHERE txid = ? AND topic = ?`, txid[:], topic); err != nil {
			t.Fatal(err)
		}
	}
}

func blobFiles(t *testing.T, s *Store) int {
	t.Helper()
	n := 0
	if err := s.Blobs.Walk(t.Context(), func(chainhash.Hash, int64) error { n++; return nil }); err != nil {
		t.Fatal(err)
	}
	return n
}

func mustCheck(t *testing.T, s *Store, what string) CheckReport {
	t.Helper()
	rep, err := s.Check(t.Context())
	if err != nil || !rep.OK() {
		t.Fatalf("%s: check %s %v (missing %v, orphans %v)", what, rep, err, rep.MissingBlobs, rep.OrphanRows)
	}
	return rep
}

func indexURL(backend, ckpt string) string {
	if backend == "sqlite" {
		return "sqlite://" + filepath.Join(ckpt, "index", "index.db")
	}
	return "pebble://" + filepath.Join(ckpt, "index")
}

// TestCheckpointInstant: admissions run all along (each the index rows and
// then its module's journal line, as the engine notifies a lookup service
// after the store) while module background work writes a file of its own
// and the index; every checkpoint's index and journal copy are one instant:
// a row for each line and a line for each row. The copy is the live
// journal's first bytes, and its blobs are every blob its index names.
func TestCheckpointInstant(t *testing.T) {
	forEach(t, func(t *testing.T, backend string) {
		ctx := t.Context()
		dir := t.TempDir()
		s := open(t, backend, dir)
		state := filepath.Join(dir, "app-state")
		if err := os.MkdirAll(filepath.Join(state, "sub"), 0o700); err != nil {
			t.Fatal(err)
		}
		journal := filepath.Join(state, "journal.jsonl")
		var gate sync.RWMutex // the pipeline's gate
		stop := make(chan struct{})
		var wg sync.WaitGroup
		var admitted atomic.Int64
		wg.Add(2)
		go func() { // admissions
			defer wg.Done()
			f, err := os.OpenFile(journal, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
			if err != nil {
				t.Error(err)
				return
			}
			defer func() { _ = f.Close() }()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				tx := mkTx(t, "inst", i)
				gate.RLock()
				err := s.InsertOutputs(ctx, "tm_a", tx.TxID(), []uint32{0, 1}, nil, beefOf(t, tx), nil)
				if err == nil {
					_, err = f.WriteString(tx.TxID().String() + "\n")
				}
				gate.RUnlock()
				if err != nil {
					t.Error(err)
					return
				}
				admitted.Add(1)
			}
		}()
		go func() { // a module's background work: its own file and the index
			defer wg.Done()
			f, err := os.OpenFile(filepath.Join(state, "sub", "bg.jsonl"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
			if err != nil {
				t.Error(err)
				return
			}
			defer func() { _ = f.Close() }()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				_, _ = fmt.Fprintf(f, "{\"bg\":%d}\n", i)
				if err := s.UpdateLastInteraction(ctx, "peer", "tm_a", float64(i)); err != nil {
					t.Error(err)
					return
				}
			}
		}()
		for admitted.Load() < 20 {
			time.Sleep(time.Millisecond)
		}
		hold := func() func() {
			gate.Lock()
			return gate.Unlock
		}
		var ckpts []CheckpointResult
		for i := 0; i < 3; i++ {
			res, err := s.Checkpoint(ctx, filepath.Join(dir, "ckpt", fmt.Sprint(i)), CheckpointOptions{
				Blobs: true, States: map[string]string{"app": state, "gone": filepath.Join(dir, "none")}, Hold: hold, Version: "test"})
			if err != nil {
				t.Fatal(err)
			}
			ckpts = append(ckpts, res)
			time.Sleep(20 * time.Millisecond)
		}
		close(stop)
		wg.Wait()
		live, err := os.ReadFile(journal)
		if err != nil {
			t.Fatal(err)
		}
		for i, res := range ckpts {
			if res.PauseMS <= 0 || res.States["app"].Files != 2 || !res.States["gone"].Absent || res.Engine != "test" {
				t.Fatalf("checkpoint %d: %+v", i, res)
			}
			if _, err := os.Stat(filepath.Join(dir, StagingDir)); !os.IsNotExist(err) {
				t.Fatalf("staging left beside the index: %v", err)
			}
			m, err := ReadManifest(res.Dir)
			if err != nil || m == nil || m.States["app"].Bytes != res.States["app"].Bytes {
				t.Fatalf("manifest %d: %+v %v", i, m, err)
			}
			copied, err := os.ReadFile(filepath.Join(res.Dir, StatesDir, "app", "journal.jsonl"))
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.HasPrefix(live, copied) || len(copied) == len(live) {
				t.Fatalf("checkpoint %d: the copy is not a strict prefix of the live journal (%d of %d bytes)", i, len(copied), len(live))
			}
			lines := map[string]bool{}
			sc := bufio.NewScanner(bytes.NewReader(copied))
			for sc.Scan() {
				lines[sc.Text()] = true
			}
			c, err := Open(ctx, Config{IndexURL: indexURL(backend, res.Dir), BlobsURL: "file://" + filepath.Join(res.Dir, "blobs"), Network: "all", Genesis: genesis})
			if err != nil {
				t.Fatal(err)
			}
			rows := map[string]int{}
			if err := c.Index.Rows(ctx, "tm_a", func(r *Record) error { rows[r.Outpoint.Txid.String()]++; return nil }); err != nil {
				t.Fatal(err)
			}
			if len(rows) != len(lines) || len(rows) == 0 {
				t.Fatalf("checkpoint %d: %d transactions in the index, %d journal lines", i, len(rows), len(lines))
			}
			for txid, n := range rows {
				if !lines[txid] || n != 2 {
					t.Fatalf("checkpoint %d: %s has %d rows and a line %v", i, txid, n, lines[txid])
				}
			}
			mustCheck(t, c, fmt.Sprintf("checkpoint %d", i))
			_ = c.Close()
		}
	})
}

// TestRestore puts a checkpoint back: the index and the state directories
// as they were, a blob lost since linked back, a payment ledger that grew
// since kept live, a state directory absent then moved aside; what was in
// place is kept beside. A running engine's index is never replaced.
func TestRestore(t *testing.T) {
	forEach(t, func(t *testing.T, backend string) {
		ctx := t.Context()
		dir := t.TempDir()
		idxURL, blobURL := urls(backend, dir)
		s, err := Open(ctx, Config{IndexURL: idxURL, BlobsURL: blobURL, Network: "all", Genesis: genesis, CacheMB: 16})
		if err != nil {
			t.Fatal(err)
		}
		app, pay, empty := filepath.Join(dir, "app"), filepath.Join(dir, "pay"), filepath.Join(dir, "empty")
		for _, d := range []string{app, pay} {
			if err := os.MkdirAll(d, 0o700); err != nil {
				t.Fatal(err)
			}
		}
		write := func(path, text string) {
			t.Helper()
			f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := f.WriteString(text); err != nil {
				t.Fatal(err)
			}
			_ = f.Close()
		}
		var a []*transaction.Transaction
		for i := 0; i < 3; i++ {
			tx := mkTx(t, "restore-a", i)
			a = append(a, tx)
			admit(t, s, "tm_a", tx)
			write(filepath.Join(app, "journal.jsonl"), tx.TxID().String()+"\n")
		}
		write(filepath.Join(pay, "payments.jsonl"), "{\"txid\":\"p1\"}\n")
		write(filepath.Join(pay, "rows.jsonl"), "r1\n")
		states := map[string]string{"app": app, "pay": pay, "empty": empty}
		ckpt := filepath.Join(dir, "backups", "c1")
		if _, err := s.Checkpoint(ctx, ckpt, CheckpointOptions{Blobs: true, States: states}); err != nil {
			t.Fatal(err)
		}
		journalAt, _ := os.ReadFile(filepath.Join(app, "journal.jsonl"))
		// Since: more admissions and lines, a payment, a state where there
		// was none, a lost blob.
		for i := 0; i < 2; i++ {
			tx := mkTx(t, "restore-b", i)
			admit(t, s, "tm_a", tx)
			write(filepath.Join(app, "journal.jsonl"), tx.TxID().String()+"\n")
		}
		write(filepath.Join(pay, "payments.jsonl"), "{\"txid\":\"p2\"}\n")
		write(filepath.Join(pay, "rows.jsonl"), "r2\n")
		if err := os.MkdirAll(empty, 0o700); err != nil {
			t.Fatal(err)
		}
		write(filepath.Join(empty, "x"), "x\n")
		if err := s.Blobs.Delete(ctx, *a[0].TxID()); err != nil {
			t.Fatal(err)
		}
		paidLive, _ := os.ReadFile(filepath.Join(pay, "payments.jsonl"))

		o := RestoreOptions{IndexURL: idxURL, BlobsURL: blobURL, States: states, KeepLive: []string{"payments.jsonl"}, Aside: "t1"}
		if backend == "pebble" {
			if _, err := Restore(ctx, ckpt, o); err == nil || !strings.Contains(err.Error(), "stop the engine") {
				t.Fatalf("restore under a running engine: %v", err)
			}
		}
		_ = s.Close()
		res, err := Restore(ctx, ckpt, o)
		if err != nil {
			t.Fatal(err)
		}
		if res.BlobsLinked != 1 || res.BlobsHeld != 2 || res.IndexAside == "" || len(res.Warnings) != 0 {
			t.Fatalf("restore: %+v", res)
		}
		if got, _ := os.ReadFile(filepath.Join(app, "journal.jsonl")); !bytes.Equal(got, journalAt) {
			t.Fatalf("journal restored %q, want %q", got, journalAt)
		}
		if got, _ := os.ReadFile(filepath.Join(pay, "payments.jsonl")); !bytes.Equal(got, paidLive) || !slices.Equal(res.States["pay"].KeptLive, []string{"payments.jsonl"}) {
			t.Fatalf("payments %q kept %v", got, res.States["pay"].KeptLive)
		}
		if got, _ := os.ReadFile(filepath.Join(pay, "rows.jsonl")); string(got) != "r1\n" {
			t.Fatalf("a state file other than the ledger: %q", got)
		}
		if _, err := os.Stat(empty); !os.IsNotExist(err) || !res.States["empty"].Absent || res.States["empty"].Aside == "" {
			t.Fatalf("a state absent in the checkpoint: %v %+v", err, res.States["empty"])
		}
		for _, aside := range []string{res.IndexAside, res.States["app"].Aside, res.States["pay"].Aside} {
			if _, err := os.Stat(aside); err != nil {
				t.Fatalf("what was in place: %v", err)
			}
		}
		r, err := Open(ctx, Config{IndexURL: idxURL, BlobsURL: blobURL, Network: "all", Genesis: genesis})
		if err != nil {
			t.Fatal(err)
		}
		rep := mustCheck(t, r, "restored")
		if rep.Transactions != 3 || rep.Outputs != 6 || len(rep.Unreferenced) != 2 {
			t.Fatalf("restored: %s", rep)
		}
		_ = r.Close()

		// A ledger that does not continue the checkpoint's: the
		// checkpoint's goes back, with a warning.
		if err := os.WriteFile(filepath.Join(pay, "payments.jsonl"), []byte("other\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		o.Aside = "t2"
		res, err = Restore(ctx, ckpt, o)
		if err != nil || len(res.Warnings) != 1 || !strings.Contains(res.Warnings[0], "does not continue") {
			t.Fatalf("a foreign ledger: %+v %v", res, err)
		}
		if got, _ := os.ReadFile(filepath.Join(pay, "payments.jsonl")); string(got) != "{\"txid\":\"p1\"}\n" {
			t.Fatalf("payments after a foreign ledger: %q", got)
		}
		// A checkpoint without a manifest (before v0.12.0): the index and
		// the blobs, a warning, no state.
		if err := os.Remove(filepath.Join(ckpt, ManifestFile)); err != nil {
			t.Fatal(err)
		}
		o.Aside = "t3"
		res, err = Restore(ctx, ckpt, o)
		if err != nil || res.Manifest != nil || len(res.Warnings) != 1 || len(res.States) != 0 {
			t.Fatalf("a checkpoint without a manifest: %+v %v", res, err)
		}
	})
}

// TestPrune: rows older than the cut go with their applied records, and a
// transaction nothing else refers to with its meta and blob; one another
// topic holds or applied stays; an applied record without rows goes once
// older than the cut (one without a time at once), a recent one stays; a
// dry run counts what the pass then removes.
func TestPrune(t *testing.T) {
	forEach(t, func(t *testing.T, backend string) {
		ctx := t.Context()
		s := open(t, backend, t.TempDir())
		var old []*transaction.Transaction
		for i := 0; i < 5; i++ {
			tx := mkTx(t, "prune-old", i)
			old = append(old, tx)
			admit(t, s, "tm_lab_a", tx)
		}
		// old[1] is also held by tm_keep; old[2] also applied by tm_keep
		// (a manager that admitted nothing); old[3] spent here.
		admit(t, s, "tm_keep", old[1])
		if err := s.InsertAppliedTransaction(ctx, &overlay.AppliedTransaction{Txid: old[2].TxID(), Topic: "tm_keep"}); err != nil {
			t.Fatal(err)
		}
		if err := s.MarkUTXOsAsSpent(ctx, []*transaction.Outpoint{op(old[3], 0)}, "tm_lab_a", old[4].TxID()); err != nil {
			t.Fatal(err)
		}
		// Applied without rows: a legacy one (no time) and, below, a recent one.
		orphan, recent := mkTx(t, "prune-orphan", 0), mkTx(t, "prune-recent", 0)
		admit(t, s, "tm_lab_a", orphan)
		for _, i := range []uint32{0, 1} {
			if err := s.DeleteOutput(ctx, op(orphan, i), "tm_lab_a"); err != nil {
				t.Fatal(err)
			}
		}
		legacyApplied(t, s, *orphan.TxID(), "tm_lab_a")
		time.Sleep(5 * time.Millisecond)
		mid := time.Now()
		time.Sleep(5 * time.Millisecond)
		var young []*transaction.Transaction
		for i := 0; i < 2; i++ {
			tx := mkTx(t, "prune-young", i)
			young = append(young, tx)
			admit(t, s, "tm_lab_a", tx)
		}
		admit(t, s, "tm_lab_a", recent)
		for _, i := range []uint32{0, 1} {
			if err := s.DeleteOutput(ctx, op(recent, i), "tm_lab_a"); err != nil {
				t.Fatal(err)
			}
		}
		o := PruneOptions{Topics: []string{"tm_lab_a"}, Keep: time.Hour, Batch: 3, Now: func() time.Time { return mid.Add(time.Hour) }}
		o.DryRun = true
		dry, err := s.Prune(ctx, o)
		if err != nil || dry.Topics["tm_lab_a"].Outputs != 10 || dry.Topics["tm_lab_a"].Transactions != 5 || dry.Topics["tm_lab_a"].Applied != 1 {
			t.Fatalf("dry run: %+v %v", dry.Topics["tm_lab_a"], err)
		}
		if n := blobFiles(t, s); n != 9 {
			t.Fatalf("a dry run removed blobs: %d left", n)
		}
		o.DryRun = false
		res, err := s.Prune(ctx, o)
		if err != nil {
			t.Fatal(err)
		}
		pt := res.Topics["tm_lab_a"]
		// Rows: the five old transactions' ten. Applied: their five and the
		// legacy orphan's. Forgotten: old 0, 3, 4 and the orphan.
		if pt.Outputs != 10 || pt.Applied != 6 || res.Transactions != 4 || res.Blobs != 4 || res.BlobBytes == 0 || pt.OldestSeconds < 0 {
			t.Fatalf("prune: %+v %+v", res, pt)
		}
		lab, keep := "tm_lab_a", "tm_keep"
		for _, tx := range old {
			if o, _ := s.FindOutput(ctx, op(tx, 0), &lab, nil, false); o != nil {
				t.Fatalf("%s kept in tm_lab_a", tx.TxID())
			}
			if ok, _ := s.DoesAppliedTransactionExist(ctx, &overlay.AppliedTransaction{Txid: tx.TxID(), Topic: lab}); ok {
				t.Fatalf("%s still applied in tm_lab_a", tx.TxID())
			}
		}
		for i, tx := range old {
			m, _ := s.Index.Tx(ctx, *tx.TxID())
			has, _ := s.Blobs.Has(ctx, *tx.TxID())
			kept := i == 1 || i == 2
			if (m != nil) != kept || has != kept {
				t.Fatalf("old %d: meta %v blob %v, want kept %v", i, m != nil, has, kept)
			}
		}
		if o, _ := s.FindOutput(ctx, op(old[1], 0), &keep, nil, true); o == nil || o.Beef == nil {
			t.Fatal("another topic's row lost its blob")
		}
		if ok, _ := s.DoesAppliedTransactionExist(ctx, &overlay.AppliedTransaction{Txid: old[2].TxID(), Topic: keep}); !ok {
			t.Fatal("another topic's applied record went")
		}
		for _, tx := range young {
			if o, _ := s.FindOutput(ctx, op(tx, 1), &lab, nil, true); o == nil || o.Beef == nil {
				t.Fatalf("a young row went: %s", tx.TxID())
			}
		}
		if ok, _ := s.DoesAppliedTransactionExist(ctx, &overlay.AppliedTransaction{Txid: recent.TxID(), Topic: lab}); !ok {
			t.Fatal("a recent applied record went")
		}
		if ok, _ := s.DoesAppliedTransactionExist(ctx, &overlay.AppliedTransaction{Txid: orphan.TxID(), Topic: lab}); ok {
			t.Fatal("a legacy applied record without rows stayed")
		}
		mustCheck(t, s, "after prune")
		if again, err := s.Prune(ctx, o); err != nil || again.Topics[lab].Outputs+again.Topics[lab].Applied+again.Transactions != 0 {
			t.Fatalf("a second pass: %+v %v", again, err)
		}
		if _, err := s.Prune(ctx, PruneOptions{Topics: []string{lab}}); err == nil {
			t.Fatal("a pass without a keep")
		}
	})
}

// TestGC: each class found by a dry run and removed by a run; protected and
// held kept; -rowless; a second run finds nothing.
func TestGC(t *testing.T) {
	forEach(t, func(t *testing.T, backend string) {
		ctx := t.Context()
		dir := t.TempDir()
		s := open(t, backend, dir)
		held, dropped, rowless, metaOnly, protected := mkTx(t, "gc", 0), mkTx(t, "gc", 1), mkTx(t, "gc", 2), mkTx(t, "gc", 3), mkTx(t, "gc", 4)
		admit(t, s, "tm_a", held, protected.TxID())
		admit(t, s, "tm_x", dropped)
		if _, _, err := s.DropTopic(ctx, "tm_x"); err != nil {
			t.Fatal(err)
		}
		admit(t, s, "tm_r", rowless)
		for _, tx := range []*transaction.Transaction{rowless, metaOnly, protected} {
			if tx != rowless {
				if err := s.InsertOutputs(ctx, "tm_m", tx.TxID(), []uint32{0, 1}, nil, beefOf(t, tx), nil); err != nil {
					t.Fatal(err)
				}
			}
			topic := "tm_m"
			if tx == rowless {
				topic = "tm_r"
			}
			for _, i := range []uint32{0, 1} {
				if err := s.DeleteOutput(ctx, op(tx, i), topic); err != nil {
					t.Fatal(err)
				}
			}
		}
		if err := s.Blobs.Delete(ctx, *metaOnly.TxID()); err != nil {
			t.Fatal(err)
		}
		if err := s.Index.SetTxBlob(ctx, *metaOnly.TxID(), false, 0); err != nil {
			t.Fatal(err)
		}
		unref := chainhash.DoubleHashH([]byte("unreferenced"))
		if err := s.Blobs.Put(ctx, unref, []byte("0123456789")); err != nil {
			t.Fatal(err)
		}
		tmp := filepath.Join(dir, "blobs", "ab", "cd", tmpPrefix+"dead")
		if err := os.MkdirAll(filepath.Dir(tmp), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(tmp, []byte("half"), 0o640); err != nil {
			t.Fatal(err)
		}
		long := time.Now().Add(-2 * time.Hour)
		if err := os.Chtimes(tmp, long, long); err != nil {
			t.Fatal(err)
		}
		before := blobFiles(t, s)
		dmeta, _ := s.Index.Tx(ctx, *dropped.TxID())

		dry, err := s.GC(ctx, GCOptions{DryRun: true, Batch: 2})
		if err != nil {
			t.Fatal(err)
		}
		if dry.Dropped.Found != 1 || dry.Dropped.Bytes != dmeta.BlobBytes || dry.RowlessTxs.Found != 1 || dry.Unreferenced.Found != 1 ||
			dry.Unreferenced.Bytes != 10 || dry.Metas.Found != 1 || dry.Temp.Found != 1 || dry.Protected.Found != 1 || dry.Transactions != 5 {
			t.Fatalf("dry run: %+v", dry)
		}
		if n := blobFiles(t, s); n != before {
			t.Fatalf("a dry run removed files: %d of %d", n, before)
		}
		if _, err := os.Stat(tmp); err != nil {
			t.Fatal("a dry run removed the temporary file")
		}
		res, err := s.GC(ctx, GCOptions{Batch: 2})
		if err != nil {
			t.Fatal(err)
		}
		if res.Dropped.Removed != 1 || res.Dropped.RemovedBytes != dmeta.BlobBytes || res.RowlessTxs.Removed != 0 || res.Unreferenced.Removed != 1 ||
			res.Metas.Removed != 1 || res.Temp.Removed != 1 {
			t.Fatalf("run: %+v", res)
		}
		for _, h := range []chainhash.Hash{*dropped.TxID(), *metaOnly.TxID()} {
			if m, _ := s.Index.Tx(ctx, h); m != nil {
				t.Fatalf("meta of %s stayed", h)
			}
		}
		for h, want := range map[chainhash.Hash]bool{*dropped.TxID(): false, unref: false, *rowless.TxID(): true, *protected.TxID(): true, *held.TxID(): true} {
			if has, _ := s.Blobs.Has(ctx, h); has != want {
				t.Fatalf("blob %s held %v, want %v", h, has, want)
			}
		}
		if _, err := os.Stat(tmp); !os.IsNotExist(err) {
			t.Fatal("the temporary file stayed")
		}
		mustCheck(t, s, "after gc")
		res, err = s.GC(ctx, GCOptions{Rowless: true})
		if err != nil || res.RowlessTxs.Removed != 1 || res.Dropped.Found+res.Unreferenced.Found+res.Metas.Found+res.Temp.Found != 0 || res.Protected.Found != 1 {
			t.Fatalf("rowless run: %+v %v", res, err)
		}
		if m, _ := s.Index.Tx(ctx, *rowless.TxID()); m == nil || m.Blob {
			t.Fatalf("rowless meta: %+v", m)
		}
		if ok, _ := s.DoesAppliedTransactionExist(ctx, &overlay.AppliedTransaction{Txid: rowless.TxID(), Topic: "tm_r"}); !ok {
			t.Fatal("the rowless transaction's applied record went")
		}
		mustCheck(t, s, "after gc -rowless")
		res, err = s.GC(ctx, GCOptions{Rowless: true})
		if err != nil || res.Dropped.Found+res.RowlessTxs.Found+res.Unreferenced.Found+res.Metas.Found+res.Temp.Found != 0 {
			t.Fatalf("a second run: %+v %v", res, err)
		}
	})
}

// TestMaintenanceRaces: gc and the prune remove transactions while the
// same transactions are admitted again (as the lane or catch-up would) and
// a checkpoint is taken: no row is ever left without its blob, and the
// checkpoint is whole. Run it under -race.
func TestMaintenanceRaces(t *testing.T) {
	forEach(t, func(t *testing.T, backend string) {
		ctx := t.Context()
		dir := t.TempDir()
		s := open(t, backend, dir)
		const n = 300
		var dropped, aged []*transaction.Transaction
		for i := 0; i < n; i++ {
			d, a := mkTx(t, "race-drop", i), mkTx(t, "race-age", i)
			dropped, aged = append(dropped, d), append(aged, a)
			admit(t, s, "tm_x", d)
			admit(t, s, "tm_lab_a", a)
		}
		if _, _, err := s.DropTopic(ctx, "tm_x"); err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		wg.Add(4)
		go func() {
			defer wg.Done()
			if _, err := s.GC(ctx, GCOptions{Batch: 16}); err != nil {
				t.Error(err)
			}
		}()
		go func() {
			defer wg.Done()
			if _, err := s.Prune(ctx, PruneOptions{Topics: []string{"tm_lab_a"}, Keep: time.Hour, Batch: 16,
				Now: func() time.Time { return time.Now().Add(2 * time.Hour) }}); err != nil {
				t.Error(err)
			}
		}()
		go func() { // the same transactions again, into another topic
			defer wg.Done()
			for i := 0; i < n; i += 2 {
				if err := s.InsertOutputs(ctx, "tm_y", dropped[i].TxID(), []uint32{0}, nil, beefOf(t, dropped[i]), nil); err != nil {
					t.Error(err)
					return
				}
				if err := s.InsertOutputs(ctx, "tm_y", aged[i].TxID(), []uint32{1}, nil, beefOf(t, aged[i]), nil); err != nil {
					t.Error(err)
					return
				}
			}
		}()
		var ckpt CheckpointResult
		go func() {
			defer wg.Done()
			time.Sleep(2 * time.Millisecond)
			var err error
			if ckpt, err = s.Checkpoint(ctx, filepath.Join(dir, "ckpt"), CheckpointOptions{Blobs: true}); err != nil {
				t.Error(err)
			}
		}()
		wg.Wait()
		mustCheck(t, s, "after the races")
		topic := "tm_y"
		for i := 0; i < n; i += 2 {
			for _, o := range []*transaction.Outpoint{op(dropped[i], 0), op(aged[i], 1)} {
				if got, err := s.FindOutput(ctx, o, &topic, nil, true); err != nil || got == nil || got.Beef == nil {
					t.Fatalf("%s admitted again without its blob: %v %v", o, got, err)
				}
			}
		}
		c, err := Open(ctx, Config{IndexURL: indexURL(backend, ckpt.Dir), BlobsURL: "file://" + filepath.Join(ckpt.Dir, "blobs"), Network: "all", Genesis: genesis})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = c.Close() }()
		mustCheck(t, c, "the checkpoint taken during the races")
	})
}

// A checkpoint taken while admissions write the same blobs again holds
// every blob its index claims. The blob walk alone can skip a file renamed
// over in the same moment (a directory read racing a rename is
// unspecified); the checkpoint links each claimed blob by name as well.
func TestACheckpointUnderRewritesHoldsEveryBlob(t *testing.T) {
	forEach(t, func(t *testing.T, backend string) {
		ctx := t.Context()
		dir := t.TempDir()
		s := open(t, backend, dir)
		const n = 300
		txs := make([]*transaction.Transaction, n)
		for i := range txs {
			txs[i] = mkTx(t, "rewrite", i)
			admit(t, s, "tm_x", txs[i])
		}
		for round := 0; round < 80; round++ {
			var stop atomic.Bool
			done := make(chan struct{})
			go func() {
				defer close(done)
				for i := 0; !stop.Load(); i = (i + 1) % n {
					if err := s.InsertOutputs(ctx, "tm_x", txs[i].TxID(), []uint32{0}, nil, beefOf(t, txs[i]), nil); err != nil {
						t.Error(err)
						return
					}
				}
			}()
			ckpt, err := s.Checkpoint(ctx, filepath.Join(dir, fmt.Sprintf("ckpt-%d", round)), CheckpointOptions{Blobs: true})
			stop.Store(true)
			<-done
			if err != nil {
				t.Fatal(err)
			}
			if ckpt.BlobFiles != n {
				t.Fatalf("round %d: the checkpoint holds %d blobs of %d", round, ckpt.BlobFiles, n)
			}
		}
	})
}

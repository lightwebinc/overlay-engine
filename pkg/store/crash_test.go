package store

import (
	"bufio"
	"context"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/overlay-engine/internal/testutil"
)

// TestCrash kills a writer mid-stream (SIGKILL, no shutdown) and reopens
// its store: every output row must have its blob (the blob is written before
// the index batch), and the index must open cleanly.
func TestCrash(t *testing.T) {
	if testing.Short() {
		t.Skip("short")
	}
	forEach(t, func(t *testing.T, backend string) {
		dir := t.TempDir()
		idx, blobs := urls(backend, dir)
		cmd := exec.Command(os.Args[0], "-test.run=^TestCrashChild$", "-test.v")
		cmd.Env = append(os.Environ(), "STORE_CRASH_INDEX="+idx, "STORE_CRASH_BLOBS="+blobs)
		out, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		cmd.Stderr = os.Stderr
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		// Let it write for a while, then kill it between two progress lines.
		sc := bufio.NewScanner(out)
		var written int
		deadline := time.Now().Add(30 * time.Second)
		for sc.Scan() && time.Now().Before(deadline) {
			line := sc.Text()
			if n, ok := strings.CutPrefix(line, "progress "); ok {
				written, _ = strconv.Atoi(n)
				if written >= 300 {
					break
				}
			}
		}
		if written < 300 {
			_ = cmd.Process.Kill()
			t.Fatalf("writer made no progress (%d)", written)
		}
		if err := cmd.Process.Signal(syscall.SIGKILL); err != nil {
			t.Fatal(err)
		}
		_ = cmd.Wait()

		s := open(t, backend, dir)
		rep, err := s.Check(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("%s after kill at >= %d admissions: %s", backend, written, rep)
		if !rep.OK() {
			t.Fatalf("inconsistent after crash: missing %v orphan %v", rep.MissingBlobs, rep.OrphanRows)
		}
		if rep.Transactions < uint64(written)/2 {
			t.Fatalf("too little survived: %d transactions for >= %d admissions", rep.Transactions, written)
		}
		// Rows that exist are complete: spent rows name their spender and
		// unspent rows are found by the scan.
		utxos, err := s.FindUTXOsForTopic(t.Context(), "tm_crash", 0, 0, true)
		if err != nil {
			t.Fatal(err)
		}
		for _, o := range utxos {
			if o.Beef == nil {
				t.Fatalf("%s without BEEF", o.Outpoint)
			}
		}
	})
}

// TestCrashChild is the writer TestCrash kills. It admits distinct
// transactions as fast as it can, each spending the previous one's output.
func TestCrashChild(t *testing.T) {
	idx, blobs := os.Getenv("STORE_CRASH_INDEX"), os.Getenv("STORE_CRASH_BLOBS")
	if idx == "" || blobs == "" {
		t.Skip("not the crash child")
	}
	ctx := context.Background()
	s, err := Open(ctx, Config{IndexURL: idx, BlobsURL: blobs, Network: "all", Genesis: genesis, WALSync: 50 * time.Millisecond, CacheMB: 16})
	if err != nil {
		t.Fatal(err)
	}
	f := testutil.NewFixture(t, 0x15)
	prev := f.Spend(t, 0)
	if err := s.InsertOutputs(ctx, "tm_crash", prev.TxID(), []uint32{0}, nil, beefOf(t, prev), nil); err != nil {
		t.Fatal(err)
	}
	for i := 1; ; i++ {
		tx := transaction.NewTransaction()
		tx.AddInputFromTx(prev, 0, f.Unlocker())
		tx.Inputs[0].SequenceNumber = uint32(i) //nolint:gosec // a counter
		tx.AddOutput(&transaction.TransactionOutput{Satoshis: prev.Outputs[0].Satoshis - 1, LockingScript: prev.Outputs[0].LockingScript})
		if err := tx.Sign(); err != nil {
			t.Fatal(err)
		}
		if err := s.MarkUTXOsAsSpent(ctx, []*transaction.Outpoint{op(prev, 0)}, "tm_crash", tx.TxID()); err != nil {
			t.Fatal(err)
		}
		if err := s.InsertOutputs(ctx, "tm_crash", tx.TxID(), []uint32{0}, []*transaction.Outpoint{op(prev, 0)}, beefOf(t, tx), nil); err != nil {
			t.Fatal(err)
		}
		if err := s.UpdateConsumedBy(ctx, op(prev, 0), "tm_crash", []*transaction.Outpoint{op(tx, 0)}); err != nil {
			t.Fatal(err)
		}
		if i%100 == 0 {
			fmt.Printf("progress %d\n", i)
		}
		prev = tx
	}
}

// TestFileBlobs: the file layout, temp + rename, and the walk.
func TestFileBlobs(t *testing.T) {
	dir := t.TempDir()
	b, err := openFileBlobs(dir, true)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	h := *testutil.NewFixture(t, 0x16).Src.TxID()
	if got, err := b.Get(ctx, h); err != nil || got != nil {
		t.Fatalf("absent: %v %v", got, err)
	}
	if err := b.Put(ctx, h, []byte("one")); err != nil {
		t.Fatal(err)
	}
	if err := b.Put(ctx, h, []byte("two")); err != nil {
		t.Fatal(err) // a rewrite replaces
	}
	if got, _ := b.Get(ctx, h); string(got) != "two" {
		t.Fatalf("%q", got)
	}
	_, path := b.path(h)
	if !strings.HasPrefix(path, filepath.Join(dir, h.String()[:2], h.String()[2:4])) {
		t.Fatalf("layout: %s", path)
	}
	if entries, _ := filepath.Glob(filepath.Join(filepath.Dir(path), ".tmp-*")); len(entries) != 0 {
		t.Fatalf("temp files left: %v", entries)
	}
	n := 0
	if err := b.Walk(ctx, func(_ chainhash.Hash, _ int64) error { n++; return nil }); err != nil || n != 1 {
		t.Fatalf("walk: %d %v", n, err)
	}
	// A snapshot holds the blob, linked, and only the shard directories
	// that hold one; a temporary file is left out.
	for i := 0; i < 50; i++ {
		_ = os.MkdirAll(filepath.Join(dir, fmt.Sprintf("%02x", i), "00"), 0o750) // empty shards
	}
	if err := os.WriteFile(filepath.Join(filepath.Dir(path), tmpPrefix+"x"), []byte("half"), 0o640); err != nil {
		t.Fatal(err)
	}
	snap := filepath.Join(t.TempDir(), "snap")
	if n, err := b.Snapshot(ctx, snap); err != nil || n != 1 {
		t.Fatalf("snapshot: %d %v", n, err)
	}
	dirs, files := 0, 0
	_ = filepath.WalkDir(snap, func(_ string, d fs.DirEntry, _ error) error {
		if d.IsDir() {
			dirs++
		} else {
			files++
		}
		return nil
	})
	if dirs != 3 || files != 1 {
		t.Fatalf("snapshot holds %d directories and %d files, want 3 and 1", dirs, files)
	}
	if st, err := os.Stat(filepath.Join(snap, h.String()[:2], h.String()[2:4], h.String()+blobExt)); err != nil || st.Sys().(*syscall.Stat_t).Nlink < 2 {
		t.Fatalf("the blob is not linked: %v", err)
	}
	if err := b.Delete(ctx, h); err != nil {
		t.Fatal(err)
	}
	if err := b.Delete(ctx, h); err != nil {
		t.Fatal(err) // absent is fine
	}
	if ok, _ := b.Has(ctx, h); ok {
		t.Fatal("still there")
	}
}

package store

import (
	"context"
	"testing"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/overlay"

	"github.com/lightwebinc/overlay-engine/internal/testutil"
)

// countingIndex counts the applied-record reads that reach the index.
type countingIndex struct {
	Index
	reads int
}

func (c *countingIndex) HasApplied(ctx context.Context, txid chainhash.Hash, topic string) (bool, error) {
	c.reads++
	return c.Index.HasApplied(ctx, txid, topic)
}

// TestAppliedMemo: a remembered answer is handed to the next question about
// its (txid, topic) in the same submission without an index read, and to
// that one only; a context without a memo reads every time.
func TestAppliedMemo(t *testing.T) {
	forEach(t, func(t *testing.T, backend string) {
		s := open(t, backend, t.TempDir())
		ci := &countingIndex{Index: s.Index}
		s.Index = ci
		f := testutil.NewFixture(t, 0x41)
		tx := f.Spend(t, 0)
		at := &overlay.AppliedTransaction{Txid: tx.TxID(), Topic: "tm_a"}
		other := &overlay.AppliedTransaction{Txid: tx.TxID(), Topic: "tm_b"}

		plain := t.Context()
		RememberApplied(plain, *at.Txid, at.Topic, true) // no memo: nothing kept
		for i := 0; i < 2; i++ {
			if ok, err := s.DoesAppliedTransactionExist(plain, at); ok || err != nil {
				t.Fatal(ok, err)
			}
		}
		if ci.reads != 2 {
			t.Fatalf("without a memo: %d reads, want 2", ci.reads)
		}

		ctx := WithAppliedMemo(t.Context())
		ci.reads = 0
		ok, err := s.DoesAppliedTransactionExist(ctx, at)
		if ok || err != nil || ci.reads != 1 {
			t.Fatalf("nothing remembered yet: %v %v, %d reads", ok, err, ci.reads)
		}
		RememberApplied(ctx, *at.Txid, at.Topic, ok)
		if ok, err := s.DoesAppliedTransactionExist(ctx, other); ok || err != nil || ci.reads != 2 {
			t.Fatalf("another topic is its own question: %v %v, %d reads", ok, err, ci.reads)
		}
		if ok, err := s.DoesAppliedTransactionExist(ctx, at); ok || err != nil || ci.reads != 2 {
			t.Fatalf("the remembered answer: %v %v, %d reads", ok, err, ci.reads)
		}
		// Taken once: the engine records the transaction, and the next
		// question reads the index again.
		if err := s.InsertAppliedTransaction(ctx, at); err != nil {
			t.Fatal(err)
		}
		if ok, err := s.DoesAppliedTransactionExist(ctx, at); !ok || err != nil || ci.reads != 3 {
			t.Fatalf("after the record: %v %v, %d reads", ok, err, ci.reads)
		}
	})
}

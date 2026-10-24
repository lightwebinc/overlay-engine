package store

import (
	"context"
	"sync"

	"github.com/bsv-blockchain/go-sdk/chainhash"
)

// appliedMemo carries, for one submission, the answers its host read to
// "did this topic apply the transaction" under the topic's lock, each for
// exactly one more asker: the engine asks the same question a moment later
// under the same lock, and DoesAppliedTransactionExist hands it the host's
// answer instead of a second index read. An answer is taken once, so any
// later question in the submission (after the engine recorded the
// transaction) reads the index.
type appliedMemo struct {
	mu sync.Mutex
	m  map[appliedRef]bool
}

type appliedRef struct {
	txid  chainhash.Hash
	topic string
}

type appliedMemoKey struct{}

// WithAppliedMemo returns ctx carrying an empty memo for one submission.
func WithAppliedMemo(ctx context.Context) context.Context {
	return context.WithValue(ctx, appliedMemoKey{}, &appliedMemo{m: map[appliedRef]bool{}})
}

// RememberApplied leaves the answer just read for (txid, topic) in ctx's
// memo for the next asker. Without a memo it does nothing.
func RememberApplied(ctx context.Context, txid chainhash.Hash, topic string, applied bool) {
	m := memoFrom(ctx)
	if m == nil {
		return
	}
	m.mu.Lock()
	m.m[appliedRef{txid, topic}] = applied
	m.mu.Unlock()
}

func memoFrom(ctx context.Context) *appliedMemo {
	m, _ := ctx.Value(appliedMemoKey{}).(*appliedMemo)
	return m
}

// take answers and forgets the remembered answer for (txid, topic).
func (m *appliedMemo) take(txid chainhash.Hash, topic string) (applied, ok bool) {
	if m == nil {
		return false, false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	r := appliedRef{txid, topic}
	applied, ok = m.m[r]
	delete(m.m, r)
	return applied, ok
}

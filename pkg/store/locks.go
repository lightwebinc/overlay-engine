package store

import (
	"encoding/binary"
	"sync"

	"github.com/bsv-blockchain/go-sdk/chainhash"
)

// locks order the store's writers against its maintenance: a checkpoint,
// block retention, the anytx prune and gc.
//
//	writes   every index write holds it shared; a checkpoint holds it
//	         exclusively while it copies the index and the state directories,
//	         so the copy is one instant of both.
//	fence    every blob deletion holds it shared; a checkpoint holds it
//	         exclusively from start to end, so its blob snapshot holds every
//	         blob its index copy refers to.
//	stripes  one per txid shard: a blob writer (an admission's blob and rows,
//	         a proof's new blob) holds its txid's stripe shared from the blob
//	         to the rows; a blob deleter holds it exclusively while it checks
//	         and removes, so it never removes a blob whose rows are being
//	         written.
//
// Order, never the reverse: fence, then a stripe, then writes. A checkpoint
// takes fence and then writes, never a stripe; nothing that holds writes
// waits for anything else. Nothing takes writes twice: a Store method that
// another calls has an unlocked form (seenHeight).
type locks struct {
	writes  sync.RWMutex
	fence   sync.RWMutex
	stripes [stripeCount]sync.RWMutex
}

// stripeCount shards the per-txid locks: a deleter blocks the admissions
// of one txid in 1024, for microseconds.
const stripeCount = 1024

func (l *locks) stripe(txid chainhash.Hash) *sync.RWMutex {
	return &l.stripes[binary.LittleEndian.Uint16(txid[:2])%stripeCount]
}

// striped runs fn holding txid's stripe exclusively. The unlock is deferred:
// a panic in fn that the host recovers (internal/safe) must not leave the
// stripe locked, or every later admission of a txid on it would wait for
// ever.
func (l *locks) striped(txid chainhash.Hash, fn func() error) error {
	stripe := l.stripe(txid)
	stripe.Lock()
	defer stripe.Unlock()
	return fn()
}

// writing runs fn holding writes shared.
func (l *locks) writing(fn func() error) error {
	l.writes.RLock()
	defer l.writes.RUnlock()
	return fn()
}

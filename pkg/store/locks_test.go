package store

import (
	"testing"

	"github.com/bsv-blockchain/go-sdk/chainhash"
)

// A panic under a stripe (which the host recovers, internal/safe) releases
// the stripe: a later admission of a txid on it must not wait for ever.
func TestStripedReleasesOnPanic(t *testing.T) {
	var l locks
	txid := chainhash.Hash{1, 2}
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("the panic did not reach the caller")
			}
		}()
		_ = l.striped(txid, func() error {
			return l.writing(func() error { panic("boom") })
		})
	}()
	if !l.stripe(txid).TryLock() {
		t.Fatal("the stripe stayed locked after a panic")
	}
	if !l.writes.TryLock() {
		t.Fatal("writes stayed locked after a panic")
	}
}

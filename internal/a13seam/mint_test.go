//go:build a13seam

package a13seam

import (
	"crypto/rand"
	"encoding/hex"
	"strconv"
	"sync"
	"testing"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/overlay-engine/internal/testutil"
)

// chain mines every probe transaction alone in a block of its own on the
// header stand-in, so admission never depends on scripts or ancestry.
type chain struct {
	mu     sync.Mutex
	height uint32
	hdr    *testutil.Headers
}

func newChain(t *testing.T) *chain {
	hdr := testutil.NewHeaders(7000, nil)
	t.Cleanup(hdr.Close)
	return &chain{height: 7000, hdr: hdr}
}

func (c *chain) mine(t *testing.T, tx *transaction.Transaction) *transaction.Transaction {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.height++
	mp, err := transaction.NewMerklePathFromCoinbaseTxid(tx.TxID(), c.height)
	if err != nil {
		t.Fatal(err)
	}
	tx.MerklePath = mp
	c.hdr.Set(c.height, *tx.TxID(), c.height)
	return tx
}

func randHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func probeScript(t *testing.T, tag, a, b, c string) *script.Script {
	t.Helper()
	s := &script.Script{}
	for _, d := range []string{tag, a, b, c} {
		if err := s.AppendPushData([]byte(d)); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.AppendOpcodes(script.Op2DROP, script.Op2DROP, script.Op1); err != nil {
		t.Fatal(err)
	}
	return s
}

func nowhere() *transaction.TransactionInput {
	var h chainhash.Hash
	_, _ = rand.Read(h[:])
	return &transaction.TransactionInput{SourceTXID: &h, UnlockingScript: &script.Script{}, SequenceNumber: transaction.DefaultSequenceNumber}
}

func (c *chain) policyTx(t *testing.T, recipient, scope string) *transaction.Transaction {
	tx := transaction.NewTransaction()
	tx.AddInput(nowhere())
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: 1, LockingScript: probeScript(t, "a13pol", recipient, scope, randHex(4))})
	return c.mine(t, tx)
}

func (c *chain) envelopeTx(t *testing.T, recipient string, pol *transaction.Transaction) *transaction.Transaction {
	tx := transaction.NewTransaction()
	tx.AddInput(nowhere())
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: 1, LockingScript: probeScript(t, "a13env", recipient, pol.TxID().String(), strconv.Itoa(0))})
	return c.mine(t, tx)
}

// policySpend spends policy output 0 of pol into a new policy for the same
// recipient.
func (c *chain) policySpend(t *testing.T, recipient string, pol *transaction.Transaction, scope string) *transaction.Transaction {
	tx := transaction.NewTransaction()
	tx.AddInput(&transaction.TransactionInput{SourceTXID: pol.TxID(), SourceTxOutIndex: 0, SourceTransaction: pol,
		UnlockingScript: &script.Script{}, SequenceNumber: transaction.DefaultSequenceNumber})
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: 1, LockingScript: probeScript(t, "a13pol", recipient, scope, randHex(4))})
	return c.mine(t, tx)
}

// combinedTx is one transaction carrying a policy (output 0) and an
// envelope for the same recipient (output 1) naming no outpoint.
func (c *chain) combinedTx(t *testing.T, recipient string) *transaction.Transaction {
	tx := transaction.NewTransaction()
	tx.AddInput(nowhere())
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: 1, LockingScript: probeScript(t, "a13pol", recipient, "everyone", randHex(4))})
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: 1, LockingScript: probeScript(t, "a13env", recipient, "", "0")})
	return c.mine(t, tx)
}

func beefOf(t *testing.T, tx *transaction.Transaction) []byte {
	t.Helper()
	b, err := tx.BEEF()
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func recipient() string { return "r-" + randHex(6) }

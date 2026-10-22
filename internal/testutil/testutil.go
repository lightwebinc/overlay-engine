// Package testutil builds BEEF objects and a stand-in for overlay-bridge's
// header read API, for the host's tests.
//
// The header API stand-in serves the bridge's NATIVE shape exactly
// (GET /v1/tip -> {hash,height,known}, GET /v1/root/{h} -> {height,merkleRoot,known},
// 404 for a height it does not hold), so the host's real tracker client
// (overlay-bridge headers/chainclient) is what the tests exercise.
package testutil

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/transaction/template/p2pkh"
)

// SourceHeight is the block the fixture's mined source sits in, alone, so
// its txid is the block's merkle root.
const SourceHeight = 100

// CarrierLockTime is the committed-record carrier's nLockTime (2100-01-01):
// non-final by design.
const CarrierLockTime = 4102444800

// Fixture is a mined source paying P2PKH outputs and spends of it.
type Fixture struct {
	Src    *transaction.Transaction
	lock   *script.Script
	unlock *p2pkh.P2PKH
	seq    uint32
}

// NewFixture builds a source whose outputs are distinct per seed, so two
// fixtures never share a txid.
func NewFixture(t testing.TB, seed byte) *Fixture {
	t.Helper()
	priv, err := ec.PrivateKeyFromWif("KznvCNc6Yf4iztSThoMH6oHWzH9EgjfodKxmeuUGPq5DEX5maspS")
	if err != nil {
		t.Fatal(err)
	}
	addr, err := script.NewAddressFromPublicKey(priv.PubKey(), true)
	if err != nil {
		t.Fatal(err)
	}
	lock, err := p2pkh.Lock(addr)
	if err != nil {
		t.Fatal(err)
	}
	unlock, err := p2pkh.Unlock(priv, nil)
	if err != nil {
		t.Fatal(err)
	}
	src := transaction.NewTransaction()
	src.AddInput(&transaction.TransactionInput{
		SourceTXID: &chainhash.Hash{1, seed}, UnlockingScript: &script.Script{}, SequenceNumber: transaction.DefaultSequenceNumber,
	})
	for i := 0; i < 4; i++ {
		src.AddOutput(&transaction.TransactionOutput{Satoshis: 100_000, LockingScript: lock})
	}
	mp, err := transaction.NewMerklePathFromCoinbaseTxid(src.TxID(), SourceHeight)
	if err != nil {
		t.Fatal(err)
	}
	src.MerklePath = mp
	return &Fixture{Src: src, lock: lock, unlock: unlock}
}

// Root is the merkle root of SourceHeight.
func (f *Fixture) Root() chainhash.Hash { return *f.Src.TxID() }

// Spend returns a signed child spending the source's output vout, with two
// outputs.
func (f *Fixture) Spend(t testing.TB, vout uint32) *transaction.Transaction {
	t.Helper()
	tx := transaction.NewTransaction()
	tx.AddInputFromTx(f.Src, vout, f.unlock)
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: 49_000, LockingScript: f.lock})
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: 49_000, LockingScript: f.lock})
	if err := tx.Sign(); err != nil {
		t.Fatal(err)
	}
	return tx
}

// Carrier is a spend made non-final the way committed-record carriers are.
func (f *Fixture) Carrier(t testing.TB, vout uint32) *transaction.Transaction {
	t.Helper()
	tx := transaction.NewTransaction()
	tx.AddInputFromTx(f.Src, vout, f.unlock)
	tx.Inputs[0].SequenceNumber = 0
	tx.LockTime = CarrierLockTime
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: 99_000, LockingScript: f.lock})
	if err := tx.Sign(); err != nil {
		t.Fatal(err)
	}
	return tx
}

// Chain spends the previous transaction's output 0, depth times, from
// output vout of the source.
func (f *Fixture) Chain(t testing.TB, vout uint32, depth int) *transaction.Transaction {
	t.Helper()
	prev := f.Spend(t, vout)
	for i := 1; i < depth; i++ {
		tx := transaction.NewTransaction()
		tx.AddInputFromTx(prev, 0, f.unlock)
		tx.AddOutput(&transaction.TransactionOutput{Satoshis: prev.Outputs[0].Satoshis - 500, LockingScript: f.lock})
		if err := tx.Sign(); err != nil {
			t.Fatal(err)
		}
		prev = tx
	}
	return prev
}

// BEEF serializes tx with its ancestry (BRC-62 V1).
func BEEF(t testing.TB, tx *transaction.Transaction) []byte {
	t.Helper()
	b, err := tx.BEEF()
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// Headers is a stand-in header API.
type Headers struct {
	*httptest.Server
	mu    sync.Mutex
	roots map[uint32]chainhash.Hash
	tip   uint32
}

// NewHeaders serves roots up to tip.
func NewHeaders(tip uint32, roots map[uint32]chainhash.Hash) *Headers {
	h := &Headers{roots: map[uint32]chainhash.Hash{}, tip: tip}
	for k, v := range roots {
		h.roots[k] = v
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/tip", func(w http.ResponseWriter, _ *http.Request) {
		h.mu.Lock()
		defer h.mu.Unlock()
		writeJSON(w, http.StatusOK, map[string]any{"hash": chainhash.Hash{}.String(), "height": h.tip, "known": true})
	})
	mux.HandleFunc("GET /v1/root/{height}", func(w http.ResponseWriter, r *http.Request) {
		n, err := strconv.ParseUint(r.PathValue("height"), 10, 32)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "height"})
			return
		}
		h.mu.Lock()
		root, ok := h.roots[uint32(n)]
		h.mu.Unlock()
		if !ok {
			writeJSON(w, http.StatusNotFound, map[string]any{"height": n})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"height": n, "merkleRoot": root.String(), "known": true})
	})
	h.Server = httptest.NewServer(mux)
	return h
}

// Set replaces the root at height (a reorg) and moves the tip.
func (h *Headers) Set(height uint32, root chainhash.Hash, tip uint32) {
	h.mu.Lock()
	h.roots[height] = root
	h.tip = tip
	h.mu.Unlock()
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	b, err := json.Marshal(v)
	if err != nil {
		panic(fmt.Sprint(err))
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_, _ = w.Write(b)
}

// Unlocker signs a spend of any output the fixture's key locks.
func (f *Fixture) Unlocker() *p2pkh.P2PKH { return f.unlock }

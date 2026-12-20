package integration

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/overlay"
	"github.com/bsv-blockchain/go-sdk/overlay/lookup"
	"github.com/bsv-blockchain/go-sdk/transaction"
	bmodule "github.com/lightwebinc/bcommon/module"

	"github.com/lightwebinc/overlay-engine/internal/testutil"
	"github.com/lightwebinc/overlay-engine/pkg/hosttest"
	"github.com/lightwebinc/overlay-engine/pkg/module"
)

// counting is a module whose state is what the engine told it: tm_count
// admits every output; ls_count answers the outpoints it holds live and how
// many admissions it was told of. Rebuilt from the rows at a start.
func init() {
	module.Register("counting", module.Adapt(func(bmodule.Host) (bmodule.Module, error) {
		return bmodule.Module{
			Topics:  map[string]bmodule.TopicManager{"tm_count": countManager{}},
			Lookups: map[string]bmodule.LookupService{"ls_count": &countIndex{held: map[transaction.Outpoint]bool{}}},
		}, nil
	}))
}

type countManager struct{}

// IdentifyAdmissibleOutputs admits every output and retains every
// previous coin (its spent row stays, as a history topic keeps it).
func (countManager) IdentifyAdmissibleOutputs(_ context.Context, beef *transaction.Beef, txid *chainhash.Hash, previousCoins []uint32) (overlay.AdmittanceInstructions, error) {
	ai := overlay.AdmittanceInstructions{OutputsToAdmit: []uint32{}, CoinsToRetain: append([]uint32{}, previousCoins...)}
	if tx := beef.FindTransactionForSigningByHash(txid); tx != nil {
		for i := range tx.Outputs {
			ai.OutputsToAdmit = append(ai.OutputsToAdmit, uint32(i)) //nolint:gosec // a test
		}
	}
	return ai, nil
}
func (countManager) GetDocumentation() string       { return "tm_count" }
func (countManager) GetMetaData() *overlay.MetaData { return &overlay.MetaData{Name: "tm_count"} }

type countIndex struct {
	mu     sync.Mutex
	held   map[transaction.Outpoint]bool
	admits int
	spends int
}

func (*countIndex) AdmissionMode() bmodule.AdmissionMode { return bmodule.AdmitLockingScript }
func (*countIndex) SpendNotificationMode() bmodule.SpendNotificationMode {
	return bmodule.SpendTxid
}
func (x *countIndex) OutputAdmittedByTopic(_ context.Context, p *bmodule.OutputAdmittedByTopic) error {
	if p.Topic == "tm_count" {
		x.mu.Lock()
		x.held[p.Outpoint] = true
		x.admits++
		x.mu.Unlock()
	}
	return nil
}
func (x *countIndex) OutputSpent(_ context.Context, p *bmodule.OutputSpent) error {
	if p.Topic == "tm_count" {
		x.mu.Lock()
		delete(x.held, p.Outpoint)
		x.spends++
		x.mu.Unlock()
	}
	return nil
}
func (x *countIndex) OutputEvicted(_ context.Context, op *transaction.Outpoint) error {
	x.mu.Lock()
	delete(x.held, *op)
	x.mu.Unlock()
	return nil
}
func (x *countIndex) Restore(_ context.Context, rows []bmodule.Output, _ bmodule.RestoreStorage) (int, error) {
	x.mu.Lock()
	defer x.mu.Unlock()
	for _, o := range rows {
		if o.Topic == "tm_count" && !o.Spent {
			x.held[o.Outpoint] = true
		}
	}
	return len(rows), nil
}
func (x *countIndex) Lookup(context.Context, *lookup.LookupQuestion) (*lookup.LookupAnswer, error) {
	x.mu.Lock()
	defer x.mu.Unlock()
	held := make([]string, 0, len(x.held))
	for op := range x.held {
		held = append(held, op.String())
	}
	sort.Strings(held)
	return &lookup.LookupAnswer{Type: lookup.AnswerTypeFreeform, Result: map[string]any{"held": held, "admits": x.admits, "spends": x.spends}}, nil
}
func (*countIndex) GetDocumentation() string       { return "ls_count" }
func (*countIndex) GetMetaData() *overlay.MetaData { return &overlay.MetaData{Name: "ls_count"} }

// TestTornBlobAtStart is the power loss of a host with the blob fsync off:
// rows survived, their blob files did not. At runtime a read of a torn
// blob changes neither the rows nor any module's state and serves nothing
// of it; a spend of a torn output is recorded as for an absent blob. A
// restart repairs: the module's restore leaves the torn rows out, and the
// objects brought again are admitted, stored and served for the outputs
// that were live, never for one a module saw spent (the engine deletes a
// spent output's row and tells the modules of every output it admits).
func TestTornBlobAtStart(t *testing.T) {
	f := testutil.NewFixture(t, 0x76)
	h := hosttest.New(t, hosttest.Options{
		Modules:  []string{"anytx", "counting"},
		Settings: map[string]string{"OVERLAY_TOPICS": "tm_a,tm_count", "OVERLAY_ANYTX_TOPICS": "tm_a"},
		Headers:  hosttest.NewHeaders(t, 200, map[uint32]chainhash.Hash{testutil.SourceHeight: f.Root()}),
	})
	const topics = "tm_a,tm_count"
	submit := func(tx *transaction.Transaction, want string) {
		t.Helper()
		if code, body := h.Submit(topics, testutil.BEEF(t, tx)); code != 200 || !strings.Contains(body, want) {
			t.Fatalf("submit %s: %d %s, want %s", tx.TxID(), code, body, want)
		}
	}
	type state struct {
		Held   []string `json:"held"`
		Admits int      `json:"admits"`
		Spends int      `json:"spends"`
	}
	module := func() state {
		t.Helper()
		code, body := h.Lookup("ls_count", `{}`)
		if code != 200 {
			t.Fatalf("lookup: %d %s", code, body)
		}
		var a struct {
			Result state `json:"result"`
		}
		if err := json.Unmarshal([]byte(body), &a); err != nil {
			t.Fatalf("%v: %s", err, body)
		}
		return a.Result
	}
	served := func(tx *transaction.Transaction, vout int) bool {
		t.Helper()
		code, body := h.Lookup("ls_anytx", outpoint(tx, vout))
		if code != 200 {
			t.Fatalf("lookup: %d %s", code, body)
		}
		var a answer
		if err := json.Unmarshal([]byte(body), &a); err != nil {
			t.Fatal(err)
		}
		if len(a.Outputs) == 0 {
			return false
		}
		raw := make([]byte, len(a.Outputs[0].Beef))
		for i, v := range a.Outputs[0].Beef {
			raw[i] = byte(v)
		}
		_, got, id, err := transaction.ParseBeef(raw)
		if err != nil || got == nil || !id.IsEqual(tx.TxID()) {
			t.Fatalf("served BEEF is not the transaction: %v", err)
		}
		return true
	}
	op := func(tx *transaction.Transaction, vout int) string {
		return tx.TxID().String() + "." + string(rune('0'+vout))
	}
	spend := func(parent *transaction.Transaction) *transaction.Transaction {
		t.Helper()
		tx := transaction.NewTransaction()
		tx.AddInputFromTx(parent, 0, f.Unlocker())
		tx.AddOutput(&transaction.TransactionOutput{Satoshis: 48_000, LockingScript: parent.Outputs[0].LockingScript})
		if err := tx.Sign(); err != nil {
			t.Fatal(err)
		}
		return tx
	}

	mixed, plain, later, parent := f.Spend(t, 0), f.Spend(t, 1), f.Spend(t, 2), f.Spend(t, 3)
	child := spend(parent) // spends parent.0, a coin tm_count retains
	submit(mixed, `"tm_count":{"outputsToAdmit":[0,1],`)
	submit(plain, `"tm_count":{"outputsToAdmit":[0,1],`)
	submit(later, `"tm_count":{"outputsToAdmit":[0,1],`)
	submit(parent, `"tm_count":{"outputsToAdmit":[0,1],`)
	submit(spend(mixed), `"tm_count":{"outputsToAdmit":[0],`) // mixed.0 spent, mixed.1 not
	submit(child, `"tm_count":{"outputsToAdmit":[0],`)
	before := module()
	if before.Admits != 10 || before.Spends != 2 || len(before.Held) != 8 || strings.Contains(strings.Join(before.Held, " "), op(mixed, 0)) {
		t.Fatalf("module before: %+v", before)
	}

	blob := func(tx *transaction.Transaction) string {
		hex := tx.TxID().String()
		return filepath.Join(h.Dir(), "blobs", hex[:2], hex[2:4], hex+".beef")
	}
	for _, tx := range []*transaction.Transaction{mixed, plain, later, child} {
		if err := os.Truncate(blob(tx), 0); err != nil {
			t.Fatal(err)
		}
	}

	// Runtime: a read of a torn blob serves nothing and changes nothing; a
	// spend of a torn output is recorded.
	if served(plain, 0) || served(later, 1) {
		t.Fatal("a torn blob was served")
	}
	submit(spend(later), `"tm_count":{"outputsToAdmit":[0],`)
	after := module()
	if after.Admits != before.Admits+1 || after.Spends != before.Spends+1 || len(after.Held) != len(before.Held) || strings.Contains(strings.Join(after.Held, " "), op(later, 0)) {
		t.Fatalf("runtime: module %+v, before %+v (want the spend's output in, later.0 out)", after, before)
	}
	_, mt := h.Get("/metrics")
	if !strings.Contains(mt, `overlay_go_store_blob_torn_total{reason="empty",result="repaired"} 0`) ||
		strings.Contains(mt, `overlay_go_store_blob_torn_total{reason="empty",result="skipped"} 0`) {
		t.Fatalf("runtime torn reads: %s", grep(mt, "blob_torn"))
	}
	if set, _ := filepath.Glob(filepath.Join(h.Dir(), "blobs", "torn", "*.torn")); len(set) != 0 {
		t.Fatalf("set aside at runtime: %v", set)
	}

	// The start repairs: the restore leaves the torn rows out.
	h.Restart()
	if _, mt := h.Get("/metrics"); !strings.Contains(mt, `overlay_go_store_blob_torn_total{reason="empty",result="repaired"} 4`) {
		t.Fatalf("not repaired at start: %s", grep(mt, "blob_torn"))
	}
	// Stopped again before the objects come back: the readmissions are in
	// the index and survive it.
	h.Restart()
	held := strings.Join(module().Held, " ")
	for _, gone := range []string{op(mixed, 0), op(mixed, 1), op(plain, 0), op(plain, 1), op(later, 0), op(later, 1), op(child, 0)} {
		if strings.Contains(held, gone) {
			t.Fatalf("restored a torn or spent output %s: %s", gone, held)
		}
	}

	// Brought again (a peer's pull, a replay, the plane): admitted for the
	// outputs whose rows the repair removed, stored and served. mixed.0 and
	// later.0 were spent: the module is never told of them again.
	// child's spend of parent.0 (a retained coin) is not told again.
	was := module()
	submit(plain, `"tm_count":{"outputsToAdmit":[0,1],`)
	submit(mixed, `"tm_count":{"outputsToAdmit":[1],`)
	submit(later, `"tm_count":{"outputsToAdmit":[1],`)
	submit(child, `"tm_count":{"outputsToAdmit":[0],`)
	if !served(plain, 0) || !served(plain, 1) || !served(mixed, 1) || !served(later, 1) || !served(child, 0) {
		t.Fatal("not served after admitted again")
	}
	check := func(when string) {
		t.Helper()
		st := module()
		held := strings.Join(st.Held, " ")
		for _, live := range []string{op(plain, 0), op(plain, 1), op(mixed, 1), op(later, 1), op(child, 0)} {
			if !strings.Contains(held, live) {
				t.Fatalf("%s: %s not held: %s", when, live, held)
			}
		}
		for _, gone := range []string{op(mixed, 0), op(later, 0), op(parent, 0)} {
			if strings.Contains(held, gone) {
				t.Fatalf("%s: a spent output came back as live %s: %s", when, gone, held)
			}
		}
	}
	check("admitted again")
	now := module()
	if got := now.Admits - was.Admits; got != 5 {
		t.Fatalf("the module was told of %d admissions, want 5", got)
	}
	if now.Spends != was.Spends {
		t.Fatalf("a readmission told the module of %d spends again", now.Spends-was.Spends)
	}
	// Applied again: a further delivery is a duplicate.
	submit(mixed, `"tm_count":{"outputsToAdmit":[],`)
	h.Restart()
	check("after a restart")
}

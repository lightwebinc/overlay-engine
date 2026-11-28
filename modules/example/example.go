// Package example is a complete module to copy from: one topic manager and
// one lookup service, written to bcommon's contract alone
// (github.com/lightwebinc/bcommon/module), registered with the engine in
// init. docs/modules.md walks through it.
//
//	tm_example   admits every data-carrier output (a locking script that
//	             starts OP_RETURN or OP_FALSE OP_RETURN) and nothing else
//	ls_example   answers the admitted outpoints the topic still holds
//	             unspent, from an index in memory rebuilt at start
//
// The binary does not import it (cmd/overlay-engine), so OVERLAY_MODULES
// cannot name it there: a binary of your own imports the package for its
// init, as cmd/overlay-engine imports the modules it mounts.
package example

import (
	"context"
	"sort"
	"sync"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/overlay"
	"github.com/bsv-blockchain/go-sdk/overlay/lookup"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	bmodule "github.com/lightwebinc/bcommon/module"

	"github.com/lightwebinc/overlay-engine/pkg/module"
)

// The names: the module in OVERLAY_MODULES, its topic and its lookup service.
const (
	Name       = "example"
	Topic      = "tm_example"
	LookupName = "ls_example"
)

// A module needing nothing of the engine beyond the contract registers
// through module.Adapt. One that reads settings or starts background work
// takes a module.Host instead (Env, Go, TakeChanges).
func init() { module.Register(Name, module.Adapt(New)) }

// New is the module's factory: the host calls it once at start, and again
// at a reload that changed a setting the module read.
func New(h bmodule.Host) (bmodule.Module, error) {
	h.Metrics().Preset("example_admitted_total", nil)
	return bmodule.Module{
		Topics:  map[string]bmodule.TopicManager{Topic: manager{host: h}},
		Lookups: map[string]bmodule.LookupService{LookupName: &index{held: map[transaction.Outpoint]bool{}}},
	}, nil
}

var (
	_ bmodule.TopicManager  = manager{}
	_ bmodule.LookupService = (*index)(nil)
	_ bmodule.SpendListener = (*index)(nil)
	_ bmodule.Restorer      = (*index)(nil)
)

// manager is the topic manager: the admission rule and nothing else.
type manager struct{ host bmodule.Host }

// IdentifyAdmissibleOutputs answers the outputs the topic admits. The
// engine has verified the object by SPV before this runs. A transaction
// that is not this topic's is an empty answer, never an error: an error
// fails the whole submission.
func (m manager) IdentifyAdmissibleOutputs(_ context.Context, beef *transaction.Beef, txid *chainhash.Hash, _ []uint32) (overlay.AdmittanceInstructions, error) {
	ai := overlay.AdmittanceInstructions{OutputsToAdmit: []uint32{}, CoinsToRetain: []uint32{}}
	if beef == nil || txid == nil {
		return ai, nil
	}
	tx := beef.FindTransactionForSigningByHash(txid)
	if tx == nil {
		return ai, nil
	}
	for i, out := range tx.Outputs {
		if out.LockingScript != nil && carrier(*out.LockingScript) {
			ai.OutputsToAdmit = append(ai.OutputsToAdmit, uint32(i)) //nolint:gosec // the BEEF parser bounds the output count
		}
	}
	if n := len(ai.OutputsToAdmit); n > 0 {
		m.host.Metrics().Inc("example_admitted_total", nil, float64(n))
	}
	return ai, nil
}

func carrier(s script.Script) bool {
	return (len(s) >= 1 && s[0] == script.OpRETURN) || (len(s) >= 2 && s[0] == script.OpFALSE && s[1] == script.OpRETURN)
}

func (manager) GetDocumentation() string {
	return "# tm_example\n\nAdmits every data-carrier output."
}

func (manager) GetMetaData() *overlay.MetaData {
	return &overlay.MetaData{Name: Topic, Description: "Admits data-carrier outputs. An example."}
}

// index is the lookup service: what the topic admitted and still holds.
type index struct {
	mu   sync.Mutex
	held map[transaction.Outpoint]bool
}

// AdmissionMode: this service needs only the outpoint, so the cheap shape.
func (*index) AdmissionMode() bmodule.AdmissionMode { return bmodule.AdmitLockingScript }

// SpendNotificationMode: told of a spend, by the spender's id.
func (*index) SpendNotificationMode() bmodule.SpendNotificationMode { return bmodule.SpendTxid }

// OutputAdmittedByTopic is called for every output any topic of the host
// admits, so a service checks the topic.
func (x *index) OutputAdmittedByTopic(_ context.Context, p *bmodule.OutputAdmittedByTopic) error {
	if p.Topic != Topic {
		return nil
	}
	x.mu.Lock()
	x.held[p.Outpoint] = true
	x.mu.Unlock()
	return nil
}

// OutputSpent implements bmodule.SpendListener.
func (x *index) OutputSpent(_ context.Context, p *bmodule.OutputSpent) error {
	if p.Topic != Topic {
		return nil
	}
	x.mu.Lock()
	delete(x.held, p.Outpoint)
	x.mu.Unlock()
	return nil
}

func (x *index) OutputEvicted(_ context.Context, op *transaction.Outpoint) error {
	x.mu.Lock()
	delete(x.held, *op)
	x.mu.Unlock()
	return nil
}

// Restore implements bmodule.Restorer: the index is in memory, so the host
// hands it the topic's unspent rows before it serves.
func (x *index) Restore(_ context.Context, outputs []bmodule.Output, _ bmodule.RestoreStorage) (int, error) {
	x.mu.Lock()
	defer x.mu.Unlock()
	n := 0
	for _, o := range outputs {
		if o.Topic == Topic && !o.Spent {
			x.held[o.Outpoint] = true
			n++
		}
	}
	return n, nil
}

// Lookup answers any question with the held outpoints, sorted. A freeform
// answer is the service's own JSON; an output-list answer names outputs and
// the engine attaches each one's BEEF.
func (x *index) Lookup(_ context.Context, _ *lookup.LookupQuestion) (*lookup.LookupAnswer, error) {
	x.mu.Lock()
	out := make([]string, 0, len(x.held))
	for op := range x.held {
		out = append(out, op.String())
	}
	x.mu.Unlock()
	sort.Strings(out)
	return &lookup.LookupAnswer{Type: lookup.AnswerTypeFreeform, Result: map[string]any{"outpoints": out}}, nil
}

func (*index) GetDocumentation() string {
	return "# ls_example\n\nAnswers the outpoints tm_example holds unspent."
}

func (*index) GetMetaData() *overlay.MetaData {
	return &overlay.MetaData{Name: LookupName, Description: "Outpoints tm_example holds. An example."}
}

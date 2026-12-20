//go:build a13seam

package a13seam

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/bsv-blockchain/go-overlay-services/pkg/core/engine"
	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/overlay"
	"github.com/bsv-blockchain/go-sdk/overlay/lookup"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	bmodule "github.com/lightwebinc/bcommon/module"

	"github.com/lightwebinc/overlay-engine/pkg/module"
)

// The probe's names.
const (
	POL  = "tm_a13pol_qzv"
	ENV  = "tm_a13env_qzv"
	LS   = "ls_a13_qzv"
	Name = "a13seam"
)

// Its settings, read through the host (module.Host.Env):
//
//	A13_NODE     the node the records go to (required)
//	A13_PATH     the path that decides: p1 (default), p2, p3 or p4
//	A13_REFUSE   how B refuses: refuse (default; a Refusal, HTTP 400),
//	             defer (a Deferral, HTTP 503), error (a plain error, HTTP
//	             500) or empty (no outputs admitted, HTTP 200)
//	A13_RETAIN   1: topic A retains a spent policy (row kept, spent)
//	A13_RESTORE  0: the lookup is not a Restorer (no index at startup)
const (
	envNode    = "A13_NODE"
	envPath    = "A13_PATH"
	envRefuse  = "A13_REFUSE"
	envRetain  = "A13_RETAIN"
	envRestore = "A13_RESTORE"
)

func init() { module.Register(Name, build) }

// record is one decision of B's manager on one envelope output.
type record struct {
	Txid      string            `json:"txid"`
	Vout      int               `json:"vout"`
	Recipient string            `json:"recipient"`
	Path      string            `json:"path"`
	Seen      map[string]string `json:"seen"`
	Admit     bool              `json:"admit"`
}

// node is what outlives a module instance: a host's decisions across its
// restarts, its own URL for p4, and the drop of the instance running.
type node struct {
	mu      sync.Mutex
	records []record
	url     string
	drop    func(ctx context.Context, op transaction.Outpoint) error
}

var (
	nodesMu sync.Mutex
	nodes   = map[string]*node{}
)

func nodeFor(name string) *node {
	nodesMu.Lock()
	defer nodesMu.Unlock()
	n := nodes[name]
	if n == nil {
		n = &node{}
		nodes[name] = n
	}
	return n
}

func (n *node) add(r record) {
	n.mu.Lock()
	n.records = append(n.records, r)
	n.mu.Unlock()
}

// recordsFor are the decisions on txid, in order.
func (n *node) recordsFor(txid string) []record {
	n.mu.Lock()
	defer n.mu.Unlock()
	var out []record
	for _, r := range n.records {
		if r.Txid == txid {
			out = append(out, r)
		}
	}
	return out
}

func (n *node) setURL(u string) {
	n.mu.Lock()
	n.url = u
	n.mu.Unlock()
}

func (n *node) selfURL() string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.url
}

type entry struct {
	recipient, scope string
	spent            bool
}

type probe struct {
	path, refuse string
	retain       bool
	st           engine.Storage
	node         *node

	mu    sync.Mutex
	index map[transaction.Outpoint]*entry
}

func build(h module.Host) (module.Module, error) {
	get := h.Env()
	name := get(envNode)
	if name == "" {
		return module.Module{}, errors.New("a13seam: A13_NODE is required")
	}
	p := &probe{path: or(get(envPath), "p1"), refuse: or(get(envRefuse), "refuse"), retain: get(envRetain) == "1",
		st: h.Storage, node: nodeFor(name), index: map[transaction.Outpoint]*entry{}}
	p.node.mu.Lock()
	p.node.drop = p.dropPolicy
	p.node.mu.Unlock()
	var ls bmodule.LookupService = &lookupSvc{p}
	if get(envRestore) != "0" {
		ls = &restorer{lookupSvc{p}}
	}
	return module.Module{
		Topics:  map[string]bmodule.TopicManager{POL: &policyManager{p}, ENV: &envelopeManager{p}},
		Lookups: map[string]bmodule.LookupService{LS: ls},
	}, nil
}

func or(v, d string) string {
	if v == "" {
		return d
	}
	return v
}

// parsed is a probe output: a policy (recipient, scope) or an envelope
// (recipient, the policy outpoint it names).
type parsed struct {
	kind, recipient, scope string
	pol                    transaction.Outpoint
}

// parse reads [tag, recipient, a, b] 2DROP 2DROP 1.
func parse(s *script.Script) (parsed, bool) {
	if s == nil {
		return parsed{}, false
	}
	c, err := s.Chunks()
	if err != nil || len(c) != 7 || c[6].Op != script.Op1 {
		return parsed{}, false
	}
	switch string(c[0].Data) {
	case "a13pol":
		return parsed{kind: "pol", recipient: string(c[1].Data), scope: string(c[2].Data)}, true
	case "a13env":
		e := parsed{kind: "env", recipient: string(c[1].Data)}
		if h, err := chainhash.NewHashFromHex(string(c[2].Data)); err == nil {
			e.pol.Txid = *h
		}
		v, _ := strconv.Atoi(string(c[3].Data))
		e.pol.Index = uint32(v) //nolint:gosec // a probe's own small index
		return e, true
	}
	return parsed{}, false
}

// scriptOf is the locking script of output op in an engine row's BEEF.
func scriptOf(o *engine.Output) *script.Script {
	if o == nil || o.Beef == nil {
		return nil
	}
	tx := o.Beef.FindTransactionByHash(&o.Outpoint.Txid)
	if tx == nil || int(o.Outpoint.Index) >= len(tx.Outputs) {
		return nil
	}
	return tx.Outputs[o.Outpoint.Index].LockingScript
}

func (p *probe) p1(ctx context.Context, e parsed) string {
	if p.st == nil {
		return "unreachable"
	}
	topic := POL
	o, err := p.st.FindOutput(ctx, &e.pol, &topic, nil, true)
	if err != nil {
		return "error:" + trim(err)
	}
	if o == nil {
		return "absent"
	}
	if o.Spent {
		return "spent"
	}
	if v, ok := parse(scriptOf(o)); ok && v.scope == "everyone" {
		return "admit"
	}
	return "scope"
}

func (p *probe) p2(ctx context.Context, e parsed) string {
	if p.st == nil {
		return "unreachable"
	}
	rows, err := p.st.FindUTXOsForTopic(ctx, POL, 0, 0, true)
	if err != nil {
		return "error:" + trim(err)
	}
	var mine []parsed
	for _, o := range rows {
		if v, ok := parse(scriptOf(o)); ok && v.recipient == e.recipient {
			mine = append(mine, v)
		}
	}
	return verdict(mine)
}

func (p *probe) p3(_ context.Context, e parsed) string {
	p.mu.Lock()
	defer p.mu.Unlock()
	var mine []parsed
	for _, v := range p.index {
		if v.recipient == e.recipient && !v.spent {
			mine = append(mine, parsed{scope: v.scope})
		}
	}
	return verdict(mine)
}

// lookupAnswer is the host's /lookup answer, BEEF as a byte array.
type lookupAnswer struct {
	Type    string `json:"type"`
	Outputs []struct {
		Beef        []int  `json:"beef"`
		OutputIndex uint32 `json:"outputIndex"`
	} `json:"outputs"`
}

var client = &http.Client{Timeout: 10 * time.Second}

func (p *probe) p4(ctx context.Context, e parsed) string {
	u := p.node.selfURL()
	if u == "" {
		return "unreachable"
	}
	q, _ := json.Marshal(map[string]any{"service": LS, "query": map[string]string{"recipient": e.recipient}})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u+"/lookup", bytes.NewReader(q))
	if err != nil {
		return "error:" + trim(err)
	}
	req.Header.Set("content-type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return "error:" + trim(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Sprintf("error-%d", resp.StatusCode)
	}
	var a lookupAnswer
	if err := json.NewDecoder(resp.Body).Decode(&a); err != nil {
		return "error:" + trim(err)
	}
	var mine []parsed
	for _, o := range a.Outputs {
		b := make([]byte, len(o.Beef))
		for i, x := range o.Beef {
			b[i] = byte(x) //nolint:gosec // JSON bytes
		}
		_, tx, _, err := transaction.ParseBeef(b)
		if err != nil || tx == nil || int(o.OutputIndex) >= len(tx.Outputs) {
			return "error:beef"
		}
		if v, ok := parse(tx.Outputs[o.OutputIndex].LockingScript); ok {
			mine = append(mine, v)
		}
	}
	return verdict(mine)
}

func verdict(mine []parsed) string {
	if len(mine) == 0 {
		return "absent"
	}
	for _, v := range mine {
		if v.scope == "everyone" {
			return "admit"
		}
	}
	return "scope"
}

func trim(err error) string {
	s := err.Error()
	if len(s) > 80 {
		s = s[:80]
	}
	return s
}

// dropPolicy is topic A's module dropping one of its outputs the way a
// module's retention does on this host (bstore): the row and the applied
// record go, and the module forgets it in its own index. The engine has
// no eviction of its own to call.
func (p *probe) dropPolicy(ctx context.Context, op transaction.Outpoint) error {
	if err := p.st.DeleteOutput(ctx, &op, POL); err != nil {
		return err
	}
	d, ok := p.st.(interface {
		DeleteAppliedTransaction(ctx context.Context, txid *chainhash.Hash, topic string) error
	})
	if !ok {
		return module.ErrCannotEvict
	}
	if err := d.DeleteAppliedTransaction(ctx, &op.Txid, POL); err != nil {
		return err
	}
	p.mu.Lock()
	delete(p.index, op)
	p.mu.Unlock()
	return nil
}

type policyManager struct{ p *probe }

func (m *policyManager) IdentifyAdmissibleOutputs(_ context.Context, beef *transaction.Beef, txid *chainhash.Hash, previousCoins []uint32) (overlay.AdmittanceInstructions, error) {
	tx := beef.FindTransactionByHash(txid)
	if tx == nil {
		return overlay.AdmittanceInstructions{}, errors.New("a13seam: no subject")
	}
	ai := overlay.AdmittanceInstructions{OutputsToAdmit: []uint32{}, CoinsToRetain: []uint32{}}
	for i, o := range tx.Outputs {
		if v, ok := parse(o.LockingScript); ok && v.kind == "pol" {
			ai.OutputsToAdmit = append(ai.OutputsToAdmit, uint32(i)) //nolint:gosec // output index
		}
	}
	if m.p.retain {
		ai.CoinsToRetain = append(ai.CoinsToRetain, previousCoins...)
	}
	return ai, nil
}

func (m *policyManager) GetDocumentation() string { return "A13 probe: policy topic" }
func (m *policyManager) GetMetaData() *overlay.MetaData {
	return &overlay.MetaData{Name: POL, Description: "A13 probe policy topic"}
}

type envelopeManager struct{ p *probe }

func (m *envelopeManager) IdentifyAdmissibleOutputs(ctx context.Context, beef *transaction.Beef, txid *chainhash.Hash, _ []uint32) (overlay.AdmittanceInstructions, error) {
	p := m.p
	tx := beef.FindTransactionByHash(txid)
	if tx == nil {
		return overlay.AdmittanceInstructions{}, errors.New("a13seam: no subject")
	}
	ai := overlay.AdmittanceInstructions{OutputsToAdmit: []uint32{}, CoinsToRetain: []uint32{}}
	refused := 0
	for i, o := range tx.Outputs {
		e, ok := parse(o.LockingScript)
		if !ok || e.kind != "env" {
			continue
		}
		seen := map[string]string{"p1": p.p1(ctx, e), "p2": p.p2(ctx, e), "p3": p.p3(ctx, e), "p4": p.p4(ctx, e)}
		admit := seen[p.path] == "admit"
		p.node.add(record{Txid: txid.String(), Vout: i, Recipient: e.recipient, Path: p.path, Seen: seen, Admit: admit})
		if admit {
			ai.OutputsToAdmit = append(ai.OutputsToAdmit, uint32(i)) //nolint:gosec // output index
		} else {
			refused++
		}
	}
	if refused > 0 && len(ai.OutputsToAdmit) == 0 {
		switch p.refuse {
		case "refuse":
			return overlay.AdmittanceInstructions{}, &bmodule.Refused{App: "a13", Reason: "policy", Detail: "envelope refused by recipient policy"}
		case "defer":
			return overlay.AdmittanceInstructions{}, &bmodule.Refused{App: "a13", Reason: "policy", Detail: "recipient policy not held yet", NotYet: true}
		case "error":
			return overlay.AdmittanceInstructions{}, errors.New("a13: envelope refused by recipient policy")
		}
	}
	return ai, nil
}

func (m *envelopeManager) GetDocumentation() string { return "A13 probe: envelope topic" }
func (m *envelopeManager) GetMetaData() *overlay.MetaData {
	return &overlay.MetaData{Name: ENV, Description: "A13 probe envelope topic"}
}

// lookupSvc indexes topic A's policies. It asks for spend notifications
// (txid): a service whose mode is none is told of no spend on this host.
type lookupSvc struct{ p *probe }

func (l *lookupSvc) AdmissionMode() bmodule.AdmissionMode { return bmodule.AdmitLockingScript }
func (l *lookupSvc) SpendNotificationMode() bmodule.SpendNotificationMode {
	return bmodule.SpendTxid
}

func (l *lookupSvc) OutputAdmittedByTopic(_ context.Context, a *bmodule.OutputAdmittedByTopic) error {
	if a.Topic != POL {
		return nil
	}
	if v, ok := parse(a.LockingScript); ok && v.kind == "pol" {
		l.p.mu.Lock()
		l.p.index[a.Outpoint] = &entry{recipient: v.recipient, scope: v.scope}
		l.p.mu.Unlock()
	}
	return nil
}

func (l *lookupSvc) OutputSpent(_ context.Context, s *bmodule.OutputSpent) error {
	if s.Topic != POL {
		return nil
	}
	l.p.mu.Lock()
	if v := l.p.index[s.Outpoint]; v != nil {
		v.spent = true
	}
	l.p.mu.Unlock()
	return nil
}

func (l *lookupSvc) OutputEvicted(_ context.Context, op *transaction.Outpoint) error {
	l.p.mu.Lock()
	delete(l.p.index, *op)
	l.p.mu.Unlock()
	return nil
}

func (l *lookupSvc) OutputNoLongerRetainedInHistory(_ context.Context, op *transaction.Outpoint, topic string) error {
	if topic == POL {
		l.p.mu.Lock()
		delete(l.p.index, *op)
		l.p.mu.Unlock()
	}
	return nil
}

func (l *lookupSvc) Lookup(_ context.Context, q *lookup.LookupQuestion) (*lookup.LookupAnswer, error) {
	var query struct {
		Recipient string `json:"recipient"`
	}
	if err := json.Unmarshal(q.Query, &query); err != nil {
		return nil, err
	}
	l.p.mu.Lock()
	defer l.p.mu.Unlock()
	a := &lookup.LookupAnswer{Type: lookup.AnswerTypeFormula}
	for op, v := range l.p.index {
		if v.recipient == query.Recipient && !v.spent {
			a.Formulas = append(a.Formulas, lookup.LookupFormula{Outpoint: &op})
		}
	}
	return a, nil
}

func (l *lookupSvc) GetDocumentation() string { return "A13 probe lookup" }
func (l *lookupSvc) GetMetaData() *overlay.MetaData {
	return &overlay.MetaData{Name: LS, Description: "A13 probe lookup"}
}

// restorer is the lookup rebuilding its index from the host's unspent rows
// at startup.
type restorer struct{ lookupSvc }

func (r *restorer) Restore(_ context.Context, rows []bmodule.Output, _ bmodule.RestoreStorage) (int, error) {
	n := 0
	r.p.mu.Lock()
	defer r.p.mu.Unlock()
	for _, o := range rows {
		if o.Topic != POL {
			continue
		}
		if v, ok := parse(o.OutputScript); ok && v.kind == "pol" {
			r.p.index[o.Outpoint] = &entry{recipient: v.recipient, scope: v.scope, spent: o.Spent}
			n++
		}
	}
	return n, nil
}

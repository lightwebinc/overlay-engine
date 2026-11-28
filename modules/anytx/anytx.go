// Package anytx is the reference module: tm_anytx admits every output of
// every object, and ls_anytx answers by outpoint from the engine's storage.
//
// It mirrors the TypeScript reference host's default manager, so two hosts
// can be compared object for object. It is deliberately trivial: the only reason two hosts
// fed the same objects may answer differently is then the thing under test,
// never an admission rule. It is not a template for a real overlay.
//
// It manages every carried topic by default (the TypeScript host's default
// posture). module.Mount refuses two modules on one topic, so a host that
// mounts an application module beside it names anytx's own topics with
// OVERLAY_ANYTX_TOPICS.
package anytx

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/bsv-blockchain/go-overlay-services/pkg/core/engine"
	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/overlay"
	"github.com/bsv-blockchain/go-sdk/overlay/lookup"
	"github.com/bsv-blockchain/go-sdk/transaction"
	bmodule "github.com/lightwebinc/bcommon/module"

	"github.com/lightwebinc/overlay-engine/pkg/module"
)

// Name is the module name in OVERLAY_MODULES.
const Name = "anytx"

// LookupName is the lookup service this module mounts.
const LookupName = "ls_anytx"

// MaxAll caps a `{all:true}` answer, as the engine's own lookup cap does on
// the TypeScript host.
const MaxAll = 1000

func init() { module.Register(Name, New) }

// New builds the module for a host.
func New(h module.Host) (module.Module, error) {
	var topics []string
	if v := strings.TrimSpace(h.Env()("OVERLAY_ANYTX_TOPICS")); v == "" {
		// Its topics follow the host's list, which then marks it to be
		// built again when the list changes.
		topics = h.CarriedTopics()
	} else {
		topics = nil
		for _, t := range strings.Split(v, ",") {
			if t = strings.TrimSpace(t); t == "" {
				return module.Module{}, errors.New("OVERLAY_ANYTX_TOPICS contains an empty entry")
			}
			topics = append(topics, t)
		}
	}
	mod := module.Module{
		Topics:  map[string]bmodule.TopicManager{},
		Lookups: map[string]bmodule.LookupService{LookupName: &Lookup{Storage: h.Storage, Topics: topics}},
	}
	for _, t := range topics {
		mod.Topics[t] = Manager{Topic: t}
	}
	return mod, nil
}

var (
	_ bmodule.TopicManager  = Manager{}
	_ bmodule.LookupService = (*Lookup)(nil)
)

// Manager admits every output of the submitted transaction. It satisfies
// bcommon's module.TopicManager; it names no needed inputs, so it is no
// InputIdentifier.
type Manager struct{ Topic string }

// IdentifyAdmissibleOutputs implements module.TopicManager. A transaction it
// cannot find is an empty admission, never an error: the object came from an
// open plane, and whatever it is, it is the sender's problem.
func (m Manager) IdentifyAdmissibleOutputs(_ context.Context, beef *transaction.Beef, txid *chainhash.Hash, _ []uint32) (overlay.AdmittanceInstructions, error) {
	ai := overlay.AdmittanceInstructions{OutputsToAdmit: []uint32{}, CoinsToRetain: []uint32{}}
	if beef == nil || txid == nil {
		return ai, nil
	}
	tx := beef.FindTransactionForSigningByHash(txid)
	if tx == nil {
		return ai, nil
	}
	for i := range tx.Outputs {
		ai.OutputsToAdmit = append(ai.OutputsToAdmit, uint32(i)) //nolint:gosec // output count is bounded by the BEEF parser
	}
	return ai, nil
}

// GetDocumentation implements module.TopicManager.
func (m Manager) GetDocumentation() string {
	return "# " + m.Topic + " (anytx)\n\nAdmits every output of every object submitted to it. A reference and parity-oracle manager, not an example to copy."
}

// GetMetaData implements module.TopicManager.
func (m Manager) GetMetaData() *overlay.MetaData {
	return &overlay.MetaData{Name: m.Topic, Description: "Admits every output. Reference and parity oracle."}
}

// Lookup answers from the engine's storage at question time. It keeps no
// index, so there is nothing to rebuild on start and no second copy of the
// set for two hosts to disagree about. It satisfies bcommon's
// module.LookupService; it listens to nothing, so it is no SpendListener,
// RetentionListener or Restorer.
type Lookup struct {
	Storage engine.Storage
	Topics  []string
}

type question struct {
	Outpoint string `json:"outpoint"`
	All      bool   `json:"all"`
	Limit    int    `json:"limit"`
}

// Lookup implements module.LookupService.
//
//	{"outpoint": "<txid>.<index>"}  that outpoint, while unspent on a carried topic
//	{"all": true, "limit": n}       unspent outpoints on carried topics, sorted, at most n (<= 1000)
func (l *Lookup) Lookup(ctx context.Context, q *lookup.LookupQuestion) (*lookup.LookupAnswer, error) {
	var qq question
	if err := json.Unmarshal(q.Query, &qq); err != nil {
		return nil, fmt.Errorf("ls_anytx: query: %w", err)
	}
	unspent := false
	switch {
	case qq.Outpoint != "":
		op, err := parseOutpoint(qq.Outpoint)
		if err != nil {
			return nil, err
		}
		for _, t := range l.Topics {
			t := t
			o, err := l.Storage.FindOutput(ctx, op, &t, &unspent, false)
			if err != nil {
				return nil, err
			}
			if o != nil {
				return &lookup.LookupAnswer{Type: lookup.AnswerTypeFormula, Formulas: []lookup.LookupFormula{{Outpoint: op}}}, nil
			}
		}
		return &lookup.LookupAnswer{Type: lookup.AnswerTypeFormula}, nil
	case qq.All:
		limit := qq.Limit
		if limit <= 0 || limit > MaxAll {
			limit = MaxAll
		}
		seen := map[string]*transaction.Outpoint{}
		for _, t := range l.Topics {
			outs, err := l.Storage.FindUTXOsForTopic(ctx, t, 0, MaxAll, false)
			if err != nil {
				return nil, err
			}
			for _, o := range outs {
				op := o.Outpoint
				seen[op.String()] = &op
			}
		}
		keys := make([]string, 0, len(seen))
		for k := range seen {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		if len(keys) > limit {
			keys = keys[:limit]
		}
		ans := &lookup.LookupAnswer{Type: lookup.AnswerTypeFormula, Formulas: make([]lookup.LookupFormula, 0, len(keys))}
		for _, k := range keys {
			ans.Formulas = append(ans.Formulas, lookup.LookupFormula{Outpoint: seen[k]})
		}
		return ans, nil
	}
	return nil, errors.New(`ls_anytx: ask {"outpoint":"<txid>.<index>"} or {"all":true}`)
}

func parseOutpoint(s string) (*transaction.Outpoint, error) {
	at := strings.LastIndexByte(s, '.')
	if at != 64 {
		return nil, fmt.Errorf("ls_anytx: outpoint %q is not <txid>.<index>", s)
	}
	txid, err := chainhash.NewHashFromHex(s[:at])
	if err != nil {
		return nil, fmt.Errorf("ls_anytx: outpoint %q: %w", s, err)
	}
	idx, err := strconv.ParseUint(s[at+1:], 10, 32)
	if err != nil || (len(s[at+1:]) > 1 && s[at+1] == '0') {
		return nil, fmt.Errorf("ls_anytx: outpoint %q: bad index", s)
	}
	return &transaction.Outpoint{Txid: *txid, Index: uint32(idx)}, nil
}

// AdmissionMode implements module.LookupService; nothing is indexed, so the
// cheapest shape is asked for.
func (*Lookup) AdmissionMode() bmodule.AdmissionMode { return bmodule.AdmitWholeTx }

// SpendNotificationMode implements module.LookupService: spends are read
// from storage at question time.
func (*Lookup) SpendNotificationMode() bmodule.SpendNotificationMode { return bmodule.SpendNone }

// OutputAdmittedByTopic implements module.LookupService; nothing is indexed.
func (*Lookup) OutputAdmittedByTopic(context.Context, *bmodule.OutputAdmittedByTopic) error {
	return nil
}

// OutputEvicted implements module.LookupService.
func (*Lookup) OutputEvicted(context.Context, *transaction.Outpoint) error { return nil }

// GetDocumentation implements module.LookupService.
func (*Lookup) GetDocumentation() string {
	return "# ls_anytx\n\nAnswers {outpoint} for one outpoint and {all:true} for the unspent outpoints this host holds, sorted."
}

// GetMetaData implements module.LookupService.
func (*Lookup) GetMetaData() *overlay.MetaData {
	return &overlay.MetaData{Name: LookupName, Description: "Answers by outpoint for every unspent output the host holds."}
}

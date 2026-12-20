package module

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/go-overlay-services/pkg/core/engine"
	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/overlay"
	"github.com/bsv-blockchain/go-sdk/overlay/lookup"
	"github.com/bsv-blockchain/go-sdk/transaction"
	bmodule "github.com/lightwebinc/bcommon/module"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/lightwebinc/overlay-engine/internal/metrics"
	"github.com/lightwebinc/overlay-engine/internal/safe"
	"github.com/lightwebinc/overlay-engine/pkg/store"
)

// TopicManager makes an engine.TopicManager of a contract manager. A manager
// that is not an InputIdentifier needs no inputs fetched.
//
// Built here, outside a host, the adapter has no Guard of the host's: a
// panic in the manager is still recovered into an error and logged (to the
// default logger), but counted nowhere and named by no module. The host
// mounts through Merge, which gives its adapters the host's Guard. The same
// holds for LookupService.
func TopicManager(tm bmodule.TopicManager) engine.TopicManager {
	return &topicAdapter{tm: tm}
}

// topicAdapter recovers a panic in the manager (internal/safe): the engine
// is handed an error, as for any manager failure, so the submission fails
// and the host and its other topics go on. mod and topic name the panic;
// Merge sets them and the guard.
type topicAdapter struct {
	tm         bmodule.TopicManager
	mod, topic string
	guard      *safe.Guard
}

func (a *topicAdapter) IdentifyAdmissibleOutputs(ctx context.Context, beef *transaction.Beef, txid *chainhash.Hash, previousCoins []uint32) (_ overlay.AdmittanceInstructions, err error) {
	defer a.guard.Catch(a.mod, "manager", &err, "topic", a.topic)
	return a.tm.IdentifyAdmissibleOutputs(ctx, beef, txid, previousCoins)
}

func (a *topicAdapter) IdentifyNeededInputs(ctx context.Context, beef *transaction.Beef, txid *chainhash.Hash) (_ []*transaction.Outpoint, err error) {
	defer a.guard.Catch(a.mod, "manager", &err, "topic", a.topic)
	if ii, ok := a.tm.(bmodule.InputIdentifier); ok {
		return ii.IdentifyNeededInputs(ctx, beef, txid)
	}
	return nil, nil
}

func (a *topicAdapter) GetDocumentation() string       { return a.tm.GetDocumentation() }
func (a *topicAdapter) GetMetaData() *overlay.MetaData { return a.tm.GetMetaData() }
func (a *topicAdapter) Contract() bmodule.TopicManager { return a.tm }

// LookupService makes an engine.LookupService of a contract service. The
// engine hands every admission as Atomic BEEF; the adapter reshapes it to
// the service's AdmissionMode, and a spend to its SpendNotificationMode,
// and leaves out what the service did not ask for.
//
// Every notification inside a submission (admitted, spent, no longer
// retained, evicted) is timed into the submission's notify stage: the
// engine tells every mounted lookup service of every admitted and spent
// output, and a service's own indexing (a journal write, say) runs there.
func LookupService(svc bmodule.LookupService) engine.LookupService {
	return &lookupAdapter{svc: svc}
}

// lookupAdapter recovers a panic in the service as topicAdapter does in a
// manager: a notification or a lookup that panics answers an error.
type lookupAdapter struct {
	svc       bmodule.LookupService
	mod, name string
	guard     *safe.Guard
	rd        Readmitter
}

// guardedReplayer recovers a panic in a module's replayer: the topic's
// replay round counts an error and the next round asks again.
type guardedReplayer struct {
	r     bmodule.Replayer
	mod   string
	guard *safe.Guard
}

func (g *guardedReplayer) Replay(ctx context.Context, r *bmodule.ReplayRequest) (_ *bmodule.ReplayAnswer, err error) {
	defer g.guard.Catch(g.mod, "replay", &err, "topic", r.Topic)
	return g.r.Replay(ctx, r)
}

// notified adds the time since start to the submission's notify stage, if
// ctx carries one (a notification outside a submission records nothing).
func notified(ctx context.Context, start time.Time) {
	metrics.StagesFrom(ctx).Add(metrics.StageNotify, time.Since(start))
}

func (a *lookupAdapter) OutputAdmittedByTopic(ctx context.Context, p *engine.OutputAdmittedByTopic) (err error) {
	defer notified(ctx, time.Now())
	defer a.guard.Catch(a.mod, "notify", &err, "lookup", a.name)
	if p == nil {
		return errors.New("module: nil admission payload")
	}
	out := &bmodule.OutputAdmittedByTopic{
		Mode:           a.svc.AdmissionMode(),
		Topic:          p.Topic,
		OffChainValues: p.OffChainValues,
	}
	switch out.Mode {
	case bmodule.AdmitLockingScript:
		beef, txid, err := transaction.NewBeefFromAtomicBytes(p.AtomicBEEF)
		if err != nil {
			return fmt.Errorf("module: admission for %s is not Atomic BEEF: %w", p.Topic, err)
		}
		tx := beef.FindTransactionByHash(txid)
		if tx == nil || int(p.OutputIndex) >= len(tx.Outputs) {
			return fmt.Errorf("module: admission %s.%d names an output the BEEF does not carry", txid, p.OutputIndex)
		}
		o := tx.Outputs[p.OutputIndex]
		out.Outpoint = transaction.Outpoint{Txid: *txid, Index: p.OutputIndex}
		out.Satoshis = o.Satoshis
		out.LockingScript = o.LockingScript
	default:
		// The whole transaction goes to the service as the engine built it;
		// only the outpoint is needed here, and the subject's txid is the
		// Atomic BEEF's header (BRC-95). The engine tells every mounted
		// service of every output, so parsing the object here would parse it
		// once per service per output, and the service parses it anyway.
		txid, err := atomicSubject(p.AtomicBEEF)
		if err != nil {
			return fmt.Errorf("module: admission for %s is not Atomic BEEF: %w", p.Topic, err)
		}
		out.Mode = bmodule.AdmitWholeTx
		out.Outpoint = transaction.Outpoint{Txid: txid, Index: p.OutputIndex}
		out.AtomicBEEF = p.AtomicBEEF
	}
	return a.svc.OutputAdmittedByTopic(ctx, out)
}

// atomicSubject reads the subject txid of an Atomic BEEF (BRC-95: the
// 0x01010101 prefix, then the subject's 32-byte hash) without parsing the
// transactions behind it.
func atomicSubject(b []byte) (chainhash.Hash, error) {
	var h chainhash.Hash
	if len(b) < 4+chainhash.HashSize || binary.LittleEndian.Uint32(b[:4]) != transaction.ATOMIC_BEEF {
		return h, errors.New("no Atomic BEEF header")
	}
	copy(h[:], b[4:4+chainhash.HashSize])
	return h, nil
}

func (a *lookupAdapter) OutputSpent(ctx context.Context, p *engine.OutputSpent) (err error) {
	defer notified(ctx, time.Now())
	defer a.guard.Catch(a.mod, "notify", &err, "lookup", a.name)
	sl, ok := a.svc.(bmodule.SpendListener)
	mode := a.svc.SpendNotificationMode()
	if !ok || mode == bmodule.SpendNone || mode == "" || p == nil || p.Outpoint == nil {
		return nil
	}
	// A readmission after a torn blob's repair repeats the spends its
	// transaction made the first time: the module was told of them then.
	if a.rd != nil && p.SpendingTxid != nil && a.rd.ReadmitSpent(*p.SpendingTxid, p.Topic, *p.Outpoint) {
		return nil
	}
	out := &bmodule.OutputSpent{Mode: mode, Outpoint: *p.Outpoint, Topic: p.Topic, SpendingTxid: p.SpendingTxid}
	switch mode {
	case bmodule.SpendScript:
		out.InputIndex, out.UnlockingScript, out.SequenceNumber = p.InputIndex, p.UnlockingScript, p.SequenceNumber
	case bmodule.SpendWholeTx:
		out.SpendingAtomicBEEF = p.SpendingAtomicBEEF
	}
	return sl.OutputSpent(ctx, out)
}

func (a *lookupAdapter) OutputNoLongerRetainedInHistory(ctx context.Context, outpoint *transaction.Outpoint, topic string) (err error) {
	defer notified(ctx, time.Now())
	defer a.guard.Catch(a.mod, "notify", &err, "lookup", a.name)
	if rl, ok := a.svc.(bmodule.RetentionListener); ok {
		return rl.OutputNoLongerRetainedInHistory(ctx, outpoint, topic)
	}
	return nil
}

func (a *lookupAdapter) OutputEvicted(ctx context.Context, outpoint *transaction.Outpoint) (err error) {
	defer notified(ctx, time.Now())
	defer a.guard.Catch(a.mod, "notify", &err, "lookup", a.name)
	return a.svc.OutputEvicted(ctx, outpoint)
}

// OutputBlockHeightUpdated has no twin in the contract: a service that
// indexes by height reads it from the engine's storage at question time.
func (a *lookupAdapter) OutputBlockHeightUpdated(context.Context, *chainhash.Hash, uint32, uint64) error {
	return nil
}

func (a *lookupAdapter) Lookup(ctx context.Context, q *lookup.LookupQuestion) (_ *lookup.LookupAnswer, err error) {
	defer a.guard.Catch(a.mod, "lookup", &err, "lookup", a.name)
	return a.svc.Lookup(ctx, q)
}

func (a *lookupAdapter) GetDocumentation() string        { return a.svc.GetDocumentation() }
func (a *lookupAdapter) GetMetaData() *overlay.MetaData  { return a.svc.GetMetaData() }
func (a *lookupAdapter) Contract() bmodule.LookupService { return a.svc }

// Output makes a contract row of an engine row. The script and satoshis
// come from the row's BEEF, which the engine's reads include when asked;
// a row read without it has neither, which a restore that needs them
// refuses through its own check.
func Output(o *engine.Output) (*bmodule.Output, error) {
	if o == nil {
		return nil, errors.New("module: nil output")
	}
	row := &bmodule.Output{
		Outpoint: o.Outpoint, Topic: o.Topic, Spent: o.Spent,
		OutputsConsumed: o.OutputsConsumed, ConsumedBy: o.ConsumedBy,
		BlockHeight: o.BlockHeight, Score: o.Score,
	}
	if o.Beef != nil {
		b, err := o.Beef.AtomicBytes(&o.Outpoint.Txid)
		if err != nil {
			return nil, fmt.Errorf("module: output %s: %w", o.Outpoint.String(), err)
		}
		row.Beef = b
		if tx := o.Beef.FindTransactionByHash(&o.Outpoint.Txid); tx != nil && int(o.Outpoint.Index) < len(tx.Outputs) {
			row.Satoshis = tx.Outputs[o.Outpoint.Index].Satoshis
			row.OutputScript = tx.Outputs[o.Outpoint.Index].LockingScript
		}
	}
	return row, nil
}

// restoreStorage is the contract's RestoreStorage over engine.Storage.
type restoreStorage struct{ st engine.Storage }

func (r *restoreStorage) FindOutput(ctx context.Context, outpoint *transaction.Outpoint, topic string) (*bmodule.Output, error) {
	var t *string
	if topic != "" {
		t = &topic
	}
	// A torn blob's row is absent to a module (pkg/store torn.go).
	o, err := r.st.FindOutput(store.WithSkipTorn(ctx), outpoint, t, nil, true)
	if err != nil || o == nil {
		return nil, err
	}
	return Output(o)
}

// DeleteOutput deletes an output from the engine's storage: what a service
// that drops an output it indexed (bsecret's outpoint rows and retention)
// asserts for on the restore seam, beyond the contract's RestoreStorage.
func (r *restoreStorage) DeleteOutput(ctx context.Context, outpoint *transaction.Outpoint, topic string) error {
	return r.st.DeleteOutput(ctx, outpoint, topic)
}

// appliedDeleter is a storage that can forget an applied transaction
// (pkg/store's Store); engine.Storage has no such member.
type appliedDeleter interface {
	DeleteAppliedTransaction(ctx context.Context, txid *chainhash.Hash, topic string) error
}

// DeleteAppliedTransaction forgets that a topic applied a transaction, so
// the same object offered again is decided afresh: what a service that
// drops an object (bstore's retention and retractions) asserts for beside
// DeleteOutput. A storage that cannot forget answers ErrCannotEvict.
func (r *restoreStorage) DeleteAppliedTransaction(ctx context.Context, txid *chainhash.Hash, topic string) error {
	d, ok := r.st.(appliedDeleter)
	if !ok {
		return ErrCannotEvict
	}
	return d.DeleteAppliedTransaction(ctx, txid, topic)
}

// ErrCannotEvict is a storage with no way to forget an applied transaction.
var ErrCannotEvict = errors.New("module: the storage cannot forget an applied transaction")

// DoesAppliedTransactionExist is whether a topic applied a transaction: a
// service's drop decided while the engine admits the object waits for the
// engine's record of it.
func (r *restoreStorage) DoesAppliedTransactionExist(ctx context.Context, txid *chainhash.Hash, topic string) (bool, error) {
	return r.st.DoesAppliedTransactionExist(ctx, &overlay.AppliedTransaction{Txid: txid, Topic: topic})
}

// contractHost is the contract's Host over the runtime's log and registry.
type contractHost struct {
	log     *slog.Logger
	metrics *hostMetrics
}

func (h *contractHost) Log(msg string, extra map[string]any) {
	if h.log == nil {
		return
	}
	keys := make([]string, 0, len(extra))
	for k := range extra {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	args := make([]any, 0, 2*len(keys))
	for _, k := range keys {
		args = append(args, k, extra[k])
	}
	h.log.Info(msg, args...)
}

func (h *contractHost) Metrics() bmodule.Metrics { return h.metrics }

// hostMetrics is the contract's Metrics over a Prometheus registry. A
// counter's label names are fixed by its first use, as the TypeScript host
// fixes them; a later call with other names is dropped rather than
// panicking the host.
type hostMetrics struct {
	reg      prometheus.Registerer
	mu       sync.Mutex
	counters map[string]*prometheus.CounterVec
	gauges   map[string]bool
}

func newHostMetrics(reg prometheus.Registerer) *hostMetrics {
	return &hostMetrics{reg: reg, counters: map[string]*prometheus.CounterVec{}, gauges: map[string]bool{}}
}

func labelNames(labels map[string]string) []string {
	names := make([]string, 0, len(labels))
	for k := range labels {
		names = append(names, k)
	}
	sort.Strings(names)
	return names
}

func (m *hostMetrics) counter(name string, labels map[string]string) prometheus.Counter {
	m.mu.Lock()
	defer m.mu.Unlock()
	vec, ok := m.counters[name]
	if !ok {
		vec = prometheus.NewCounterVec(prometheus.CounterOpts{Name: name, Help: "Module counter " + name + "."}, labelNames(labels))
		if m.reg != nil {
			if err := m.reg.Register(vec); err != nil {
				var are prometheus.AlreadyRegisteredError
				if !errors.As(err, &are) {
					return nil
				}
				if existing, ok := are.ExistingCollector.(*prometheus.CounterVec); ok {
					vec = existing
				} else {
					return nil
				}
			}
		}
		m.counters[name] = vec
	}
	c, err := vec.GetMetricWith(prometheus.Labels(labels))
	if err != nil {
		return nil
	}
	return c
}

func (m *hostMetrics) Inc(name string, labels map[string]string, by float64) {
	if c := m.counter(name, labels); c != nil && by > 0 {
		c.Add(by)
	}
}

func (m *hostMetrics) Preset(name string, labels map[string]string) {
	m.counter(name, labels)
}

// Gauge binds name to fn. A gauge is registered once per registry and reads
// the function bound last, so a module built again by a reload (host
// Reloader) reports its new instance rather than the one it replaced.
func (m *hostMetrics) Gauge(name string, fn func() float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.gauges[name] || m.reg == nil {
		return
	}
	key := gaugeKey{m.reg, name}
	gaugesMu.Lock()
	defer gaugesMu.Unlock()
	if b, ok := bound[key]; ok {
		b.fn.Store(&fn)
		m.gauges[name] = true
		return
	}
	b := &boundGauge{}
	b.fn.Store(&fn)
	g := prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: name, Help: "Module gauge " + name + "."}, func() float64 { return (*b.fn.Load())() })
	if err := m.reg.Register(g); err != nil {
		return
	}
	bound[key] = b
	m.gauges[name] = true
}

// gaugeKey is one gauge of one registry.
type gaugeKey struct {
	reg  prometheus.Registerer
	name string
}

// boundGauge is a registered gauge's function, which a later Gauge of the
// same name on the same registry replaces.
type boundGauge struct {
	fn atomic.Pointer[func() float64]
}

var (
	gaugesMu sync.Mutex
	bound    = map[gaugeKey]*boundGauge{}
)

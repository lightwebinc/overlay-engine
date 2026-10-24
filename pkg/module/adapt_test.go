package module

import (
	"context"
	"testing"

	"github.com/bsv-blockchain/go-overlay-services/pkg/core/engine"
	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/overlay"
	"github.com/bsv-blockchain/go-sdk/overlay/lookup"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	bmodule "github.com/lightwebinc/bcommon/module"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	enginetest "github.com/lightwebinc/overlay-engine/internal/testutil"
)

// stubManager is the smallest contract manager: no InputIdentifier.
type stubManager struct{}

func (stubManager) IdentifyAdmissibleOutputs(context.Context, *transaction.Beef, *chainhash.Hash, []uint32) (overlay.AdmittanceInstructions, error) {
	return overlay.AdmittanceInstructions{OutputsToAdmit: []uint32{0}}, nil
}
func (stubManager) GetDocumentation() string       { return "doc" }
func (stubManager) GetMetaData() *overlay.MetaData { return &overlay.MetaData{Name: "stub"} }

// stubLookup records what the adapter hands it. Its modes are settable so
// one type covers every reshaping; it is a SpendListener and a Restorer.
type stubLookup struct {
	admit    bmodule.AdmissionMode
	spend    bmodule.SpendNotificationMode
	admitted []*bmodule.OutputAdmittedByTopic
	spent    []*bmodule.OutputSpent
	restored int
}

func (s *stubLookup) AdmissionMode() bmodule.AdmissionMode { return s.admit }
func (s *stubLookup) SpendNotificationMode() bmodule.SpendNotificationMode {
	return s.spend
}
func (s *stubLookup) OutputAdmittedByTopic(_ context.Context, p *bmodule.OutputAdmittedByTopic) error {
	s.admitted = append(s.admitted, p)
	return nil
}
func (s *stubLookup) OutputSpent(_ context.Context, p *bmodule.OutputSpent) error {
	s.spent = append(s.spent, p)
	return nil
}
func (s *stubLookup) OutputEvicted(context.Context, *transaction.Outpoint) error { return nil }
func (s *stubLookup) Lookup(context.Context, *lookup.LookupQuestion) (*lookup.LookupAnswer, error) {
	return &lookup.LookupAnswer{Type: lookup.AnswerTypeFreeform}, nil
}
func (s *stubLookup) GetDocumentation() string       { return "doc" }
func (s *stubLookup) GetMetaData() *overlay.MetaData { return &overlay.MetaData{Name: "stub"} }
func (s *stubLookup) Restore(_ context.Context, outs []bmodule.Output, _ bmodule.RestoreStorage) (int, error) {
	s.restored = len(outs)
	return len(outs), nil
}

// atomicTx builds one transaction with two outputs and its Atomic BEEF.
func atomicTx(t *testing.T) (*transaction.Transaction, []byte) {
	t.Helper()
	// No inputs: Atomic BEEF carries every ancestor, and a test wants none.
	tx := transaction.NewTransaction()
	for i, sats := range []uint64{500, 700} {
		s := &script.Script{}
		_ = s.AppendPushData([]byte{byte(i)})
		tx.AddOutput(&transaction.TransactionOutput{Satoshis: sats, LockingScript: s})
	}
	beef, err := transaction.NewBeefFromTransaction(tx)
	if err != nil {
		t.Fatal(err)
	}
	b, err := beef.AtomicBytes(tx.TxID())
	if err != nil {
		t.Fatal(err)
	}
	return tx, b
}

func TestTopicAdapterDefaultsNeededInputs(t *testing.T) {
	tm := TopicManager(stubManager{})
	ins, err := tm.IdentifyNeededInputs(context.Background(), nil, nil)
	if err != nil || ins != nil {
		t.Fatalf("got %v, %v; want nil, nil", ins, err)
	}
	ai, err := tm.IdentifyAdmissibleOutputs(context.Background(), nil, nil, nil)
	if err != nil || len(ai.OutputsToAdmit) != 1 {
		t.Fatalf("got %+v, %v", ai, err)
	}
	if tm.GetMetaData().Name != "stub" || tm.GetDocumentation() != "doc" {
		t.Fatal("metadata not passed through")
	}
}

func TestLookupAdapterReshapesAdmissionByMode(t *testing.T) {
	tx, atomic := atomicTx(t)
	for _, mode := range []bmodule.AdmissionMode{bmodule.AdmitLockingScript, bmodule.AdmitWholeTx} {
		svc := &stubLookup{admit: mode}
		ls := LookupService(svc)
		err := ls.OutputAdmittedByTopic(context.Background(), &engine.OutputAdmittedByTopic{
			Topic: "tm_x", OutputIndex: 1, AtomicBEEF: atomic, OffChainValues: []byte("ocv"),
		})
		if err != nil {
			t.Fatalf("%s: %v", mode, err)
		}
		if len(svc.admitted) != 1 {
			t.Fatalf("%s: %d admissions", mode, len(svc.admitted))
		}
		p := svc.admitted[0]
		if p.Mode != mode || p.Topic != "tm_x" || p.Outpoint.Index != 1 || p.Outpoint.Txid != *tx.TxID() || string(p.OffChainValues) != "ocv" {
			t.Fatalf("%s: payload %+v", mode, p)
		}
		switch mode {
		case bmodule.AdmitLockingScript:
			if p.Satoshis != 700 || p.LockingScript == nil || p.AtomicBEEF != nil {
				t.Fatalf("locking-script payload %+v", p)
			}
		case bmodule.AdmitWholeTx:
			if p.Satoshis != 0 || p.LockingScript != nil || string(p.AtomicBEEF) != string(atomic) {
				t.Fatalf("whole-tx payload %+v", p)
			}
		}
	}
	// An admission that names an output the BEEF lacks is refused, never
	// indexed.
	svc := &stubLookup{admit: bmodule.AdmitLockingScript}
	if err := LookupService(svc).OutputAdmittedByTopic(context.Background(), &engine.OutputAdmittedByTopic{Topic: "tm_x", OutputIndex: 9, AtomicBEEF: atomic}); err == nil {
		t.Fatal("output 9 admitted")
	}
	if err := LookupService(svc).OutputAdmittedByTopic(context.Background(), &engine.OutputAdmittedByTopic{Topic: "tm_x", AtomicBEEF: []byte("not beef")}); err == nil {
		t.Fatal("non-BEEF admitted")
	}
	// A whole-transaction service gets the subject from the header alone;
	// bytes without the Atomic BEEF header are refused there too.
	whole := &stubLookup{admit: bmodule.AdmitWholeTx}
	for _, bad := range [][]byte{nil, []byte("not beef"), atomic[:35], append([]byte{0x02, 0x01, 0x01, 0x01}, atomic[4:]...)} {
		if err := LookupService(whole).OutputAdmittedByTopic(context.Background(), &engine.OutputAdmittedByTopic{Topic: "tm_x", AtomicBEEF: bad}); err == nil {
			t.Fatalf("whole-tx admission of %x accepted", bad)
		}
	}
	if len(whole.admitted) != 0 {
		t.Fatalf("%d refused admissions reached the service", len(whole.admitted))
	}
}

func TestLookupAdapterReshapesSpendByMode(t *testing.T) {
	op := &transaction.Outpoint{Txid: chainhash.Hash{2}, Index: 3}
	spender := &chainhash.Hash{4}
	us := &script.Script{}
	full := &engine.OutputSpent{Outpoint: op, Topic: "tm_x", SpendingTxid: spender, InputIndex: 5, UnlockingScript: us, SequenceNumber: 6, SpendingAtomicBEEF: []byte("atomic")}
	for mode, want := range map[bmodule.SpendNotificationMode]bmodule.OutputSpent{
		bmodule.SpendTxid:    {Mode: bmodule.SpendTxid, Outpoint: *op, Topic: "tm_x", SpendingTxid: spender},
		bmodule.SpendScript:  {Mode: bmodule.SpendScript, Outpoint: *op, Topic: "tm_x", SpendingTxid: spender, InputIndex: 5, UnlockingScript: us, SequenceNumber: 6},
		bmodule.SpendWholeTx: {Mode: bmodule.SpendWholeTx, Outpoint: *op, Topic: "tm_x", SpendingTxid: spender, SpendingAtomicBEEF: []byte("atomic")},
	} {
		svc := &stubLookup{spend: mode}
		if err := LookupService(svc).OutputSpent(context.Background(), full); err != nil {
			t.Fatal(err)
		}
		if len(svc.spent) != 1 {
			t.Fatalf("%s: %d spends", mode, len(svc.spent))
		}
		got := *svc.spent[0]
		if got.Mode != want.Mode || got.Outpoint != want.Outpoint || got.Topic != want.Topic || got.SpendingTxid != want.SpendingTxid ||
			got.InputIndex != want.InputIndex || got.UnlockingScript != want.UnlockingScript || got.SequenceNumber != want.SequenceNumber ||
			string(got.SpendingAtomicBEEF) != string(want.SpendingAtomicBEEF) {
			t.Fatalf("%s: got %+v, want %+v", mode, got, want)
		}
	}
	none := &stubLookup{spend: bmodule.SpendNone}
	if err := LookupService(none).OutputSpent(context.Background(), full); err != nil || len(none.spent) != 0 {
		t.Fatalf("none: %v, %d spends", err, len(none.spent))
	}
	// No RetentionListener: the notice is dropped, not an error.
	if err := LookupService(none).OutputNoLongerRetainedInHistory(context.Background(), op, "tm_x"); err != nil {
		t.Fatal(err)
	}
}

func TestOutputCarriesScriptAndSatoshis(t *testing.T) {
	tx, atomic := atomicTx(t)
	beef, _, err := transaction.NewBeefFromAtomicBytes(atomic)
	if err != nil {
		t.Fatal(err)
	}
	row, err := Output(&engine.Output{Outpoint: transaction.Outpoint{Txid: *tx.TxID(), Index: 0}, Topic: "tm_x", Beef: beef, BlockHeight: 7, Score: 1.5})
	if err != nil {
		t.Fatal(err)
	}
	if row.Satoshis != 500 || row.OutputScript == nil || row.Topic != "tm_x" || row.BlockHeight != 7 || row.Score != 1.5 || len(row.Beef) == 0 {
		t.Fatalf("row %+v", row)
	}
	bare, err := Output(&engine.Output{Outpoint: transaction.Outpoint{Txid: *tx.TxID()}})
	if err != nil || bare.Beef != nil || bare.Satoshis != 0 {
		t.Fatalf("bare row %+v, %v", bare, err)
	}
}

func TestMountCollectsRestorers(t *testing.T) {
	h := Host{Topics: []string{"tm_a", "tm_b"}}
	m, err := Mount([]string{"t-one", "t-two"}, h, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(m.Restorers) != 2 {
		t.Fatalf("restorers %v", m.Restorers)
	}
}

func TestContractHostMetrics(t *testing.T) {
	reg := prometheus.NewRegistry()
	ch := Host{Registerer: reg}.Contract()
	ch.Log("hello", map[string]any{"k": 1})
	ch.Metrics().Preset("stub_events_total", map[string]string{"kind": "a"})
	ch.Metrics().Inc("stub_events_total", map[string]string{"kind": "b"}, 2)
	ch.Metrics().Inc("stub_events_total", map[string]string{"kind": "b"}, 1)
	// Other label names than the first use: dropped, never a panic.
	ch.Metrics().Inc("stub_events_total", map[string]string{"other": "x"}, 1)
	ch.Metrics().Gauge("stub_level", func() float64 { return 4 })
	ch.Metrics().Gauge("stub_level", func() float64 { return 5 })
	if got := testutil.ToFloat64(mustCounter(t, reg, "stub_events_total", "kind", "b")); got != 3 {
		t.Fatalf("b = %v", got)
	}
	if got := testutil.ToFloat64(mustCounter(t, reg, "stub_events_total", "kind", "a")); got != 0 {
		t.Fatalf("a = %v", got)
	}
	n, err := testutil.GatherAndCount(reg, "stub_level")
	if err != nil || n != 1 {
		t.Fatalf("gauge series %d, %v", n, err)
	}
}

func mustCounter(t *testing.T, reg *prometheus.Registry, name, k, v string) prometheus.Collector {
	t.Helper()
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
		for _, m := range mf.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == k && l.GetValue() == v {
					c := prometheus.NewCounter(prometheus.CounterOpts{Name: name})
					c.Add(m.GetCounter().GetValue())
					return c
				}
			}
		}
	}
	t.Fatalf("%s{%s=%s} not gathered", name, k, v)
	return nil
}

// The lookup adapter's cost per service per admitted output, before (a
// full Atomic BEEF parse) and after (the header alone), on the step-load
// corpus' simple shape: a P2PKH spend of a mined parent.
func BenchmarkAdmissionSubject(b *testing.B) {
	f := enginetest.NewFixture(b, 9)
	beef, _, txid, err := transaction.ParseBeef(enginetest.BEEF(b, f.Spend(b, 0)))
	if err != nil {
		b.Fatal(err)
	}
	atomic, err := beef.AtomicBytes(txid)
	if err != nil {
		b.Fatal(err)
	}
	b.Run("parse", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, _, err := transaction.NewBeefFromAtomicBytes(atomic); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("header", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := atomicSubject(atomic); err != nil {
				b.Fatal(err)
			}
		}
	})
}

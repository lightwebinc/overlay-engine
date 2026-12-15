package pipeline

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-overlay-services/pkg/core/engine"
	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/overlay"
	"github.com/bsv-blockchain/go-sdk/transaction"
	bmodule "github.com/lightwebinc/bcommon/module"
	"github.com/lightwebinc/overlay-bridge/pkg/spv"
	promtest "github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/lightwebinc/overlay-engine/internal/metrics"
	"github.com/lightwebinc/overlay-engine/internal/testutil"
	"github.com/lightwebinc/overlay-engine/internal/tracker"
	"github.com/lightwebinc/overlay-engine/pkg/module"
)

// newPipeline has an engine with NO topic managers: an object that passes
// every host stage then stops at the engine with unknown-topic, so the
// stages before it are tested without storage.
func newPipeline(t *testing.T, f *testutil.Fixture) (*Pipeline, *metrics.Metrics) {
	t.Helper()
	hdr := testutil.NewHeaders(200, map[uint32]chainhash.Hash{testutil.SourceHeight: f.Root()})
	t.Cleanup(hdr.Close)
	m := metrics.New([]string{"tm_a"})
	m.PresetModules([]string{"anytx"})
	trk := tracker.NewBridge(hdr.URL)
	p := &Pipeline{Engine: engine.NewEngine(&engine.Config{ChainTracker: trk}), Tracker: trk,
		Network: spv.NetworkAll, Metrics: m, Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Modules: map[string]string{"tm_a": "anytx"}}
	p.Engine.Verifier = p.EngineVerifier
	return p, m
}

func TestValidReachesEngine(t *testing.T) {
	f := testutil.NewFixture(t, 1)
	p, m := newPipeline(t, f)
	_, err := p.Submit(t.Context(), testutil.BEEF(t, f.Spend(t, 0)), []string{"tm_a"})
	if KindOf(err) != KindMalformed { // unknown-topic, from the engine
		t.Fatalf("err %v", err)
	}
	if got := promtest.ToFloat64(m.Verify.WithLabelValues("ok", "")); got != 1 {
		t.Fatalf("verify ok %v", got)
	}
	for _, s := range []string{"parse", "merkle", "scripts", "fee", "lock"} {
		if n := stageCount(t, m, s); n != 1 {
			t.Fatalf("stage %s observed %d times, want 1", s, n)
		}
	}
	if n := stageCount(t, m, "commit"); n != 0 {
		t.Fatalf("commit observed %d times before any commit", n)
	}
}

func TestCarrierAdmittedUnderFinalityIgnore(t *testing.T) {
	f := testutil.NewFixture(t, 2)
	p, m := newPipeline(t, f)
	_, err := p.Submit(t.Context(), testutil.BEEF(t, f.Carrier(t, 0)), []string{"tm_a"})
	if KindOf(err) != KindMalformed {
		t.Fatalf("a non-final carrier must pass SPV under finality ignore: %v", err)
	}
	p.Finality = spv.FinalityRequire
	_, err = p.Submit(t.Context(), testutil.BEEF(t, f.Carrier(t, 1)), []string{"tm_a"})
	if KindOf(err) != KindRefused {
		t.Fatalf("finality require must refuse the carrier: %v", err)
	}
	if got := promtest.ToFloat64(m.Verify.WithLabelValues("refused", "structure")); got != 1 {
		t.Fatalf("refused/structure %v", got)
	}
}

func TestRefusals(t *testing.T) {
	f := testutil.NewFixture(t, 3)
	p, m := newPipeline(t, f)
	bad := f.Spend(t, 0)
	bad.Inputs[0].UnlockingScript = f.Spend(t, 1).Inputs[0].UnlockingScript
	if _, err := p.Submit(t.Context(), testutil.BEEF(t, bad), []string{"tm_a"}); KindOf(err) != KindRefused {
		t.Fatalf("bad script: %v", err)
	}
	if _, err := p.Submit(t.Context(), []byte{1, 2, 3, 4, 5}, []string{"tm_a"}); KindOf(err) != KindMalformed {
		t.Fatalf("garbage: %v", err)
	}
	other := testutil.NewFixture(t, 4) // its source's root is not in the header store
	if _, err := p.Submit(t.Context(), testutil.BEEF(t, other.Spend(t, 0)), []string{"tm_a"}); KindOf(err) != KindRefused {
		t.Fatalf("unknown root: %v", err)
	}
	if got := promtest.ToFloat64(m.Submits.WithLabelValues("refused")); got != 2 {
		t.Fatalf("refused %v", got)
	}
}

func TestTrackerDownIsUnavailable(t *testing.T) {
	f := testutil.NewFixture(t, 5)
	p, _ := newPipeline(t, f)
	p.Tracker = tracker.NewBridge("http://127.0.0.1:1")
	if _, err := p.Submit(t.Context(), testutil.BEEF(t, f.Spend(t, 0)), []string{"tm_a"}); KindOf(err) != KindUnavailable {
		t.Fatalf("tracker down must not read as invalid: %v", err)
	}
}

// A proof for a block the header source has not taken yet (the bridge's lane
// brought it first) is no verdict now, answered 503 so the submitter sends
// again, and passes once the source holds the block.
func TestProofAboveTheSourceTipIsNotYet(t *testing.T) {
	f := testutil.NewFixture(t, 7)
	hdr := testutil.NewHeaders(testutil.SourceHeight-1, nil)
	t.Cleanup(hdr.Close)
	p, m := newPipeline(t, f)
	p.Tracker = tracker.NewBridge(hdr.URL)
	if _, err := p.Submit(t.Context(), testutil.BEEF(t, f.Spend(t, 0)), []string{"tm_a"}); KindOf(err) != KindUnavailable {
		t.Fatalf("a block the source has not taken must not read as invalid: %v", err)
	}
	if got := promtest.ToFloat64(m.Verify.WithLabelValues("error", "not_yet")); got != 1 {
		t.Fatalf("error/not_yet %v", got)
	}
	hdr.Set(testutil.SourceHeight, f.Root(), testutil.SourceHeight)
	if _, err := p.Submit(t.Context(), testutil.BEEF(t, f.Spend(t, 0)), []string{"tm_a"}); KindOf(err) != KindMalformed { // unknown-topic: SPV passed
		t.Fatalf("once the source holds the block: %v", err)
	}
}

func TestFeeFloor(t *testing.T) {
	f := testutil.NewFixture(t, 6)
	p, _ := newPipeline(t, f)
	p.MinFeeSatPerKB = 1_000_000 // the spend pays 2000 sat for ~226 bytes
	if _, err := p.Submit(t.Context(), testutil.BEEF(t, f.Spend(t, 0)), []string{"tm_a"}); KindOf(err) != KindRefused {
		t.Fatalf("fee floor: %v", err)
	}
	p.MinFeeSatPerKB = 1
	if _, err := p.Submit(t.Context(), testutil.BEEF(t, f.Spend(t, 1)), []string{"tm_a"}); KindOf(err) != KindMalformed {
		t.Fatalf("fee above floor: %v", err)
	}
}

func TestWorkCounters(t *testing.T) {
	f := testutil.NewFixture(t, 7)
	p, m := newPipeline(t, f)
	tx := f.Chain(t, 0, 4)
	if d := ancestorDepth(tx); d != 3 {
		t.Fatalf("depth %d, want 3", d)
	}
	_, _ = p.Submit(t.Context(), testutil.BEEF(t, tx), []string{"tm_a"})
	if got := promtest.CollectAndCount(m.ObjectDepth); got != 1 {
		t.Fatalf("depth series %d", got)
	}
}

func TestEngineVerifierFallback(t *testing.T) {
	f := testutil.NewFixture(t, 8)
	p, _ := newPipeline(t, f)
	good := f.Spend(t, 0)
	if err := p.EngineVerifier(t.Context(), good, good.TxID()); err != nil {
		t.Fatalf("good, unvouched: %v", err)
	}
	bad := f.Spend(t, 1)
	bad.Inputs[0].UnlockingScript = f.Spend(t, 2).Inputs[0].UnlockingScript
	if err := p.EngineVerifier(t.Context(), bad, bad.TxID()); err == nil {
		t.Fatal("a bad transaction that did not come through the pipeline was accepted")
	}
}

func stageCount(t *testing.T, m *metrics.Metrics, stage string) uint64 {
	t.Helper()
	mfs, err := m.Reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, mf := range mfs {
		if mf.GetName() != "overlay_go_admission_stage_seconds" {
			continue
		}
		for _, mm := range mf.GetMetric() {
			for _, l := range mm.GetLabel() {
				if l.GetName() == "stage" && l.GetValue() == stage {
					return mm.GetHistogram().GetSampleCount()
				}
			}
		}
	}
	t.Fatalf("no series for stage %s", stage)
	return 0
}

func TestModuleOf(t *testing.T) {
	p := &Pipeline{Modules: map[string]string{"tm_a": "anytx", "tm_b": "anytx", "tm_s": "bstore"}}
	for _, c := range []struct {
		topics []string
		want   string
	}{
		{[]string{"tm_a"}, "anytx"},
		{[]string{"tm_a", "tm_b"}, "anytx"},
		{[]string{"tm_s"}, "bstore"},
		{[]string{"tm_a", "tm_s"}, metrics.ModuleMulti},
		{[]string{"tm_x"}, metrics.ModuleNone},
		{[]string{"tm_a", "tm_x"}, metrics.ModuleMulti},
		{nil, metrics.ModuleNone},
	} {
		if got := p.moduleOf(c.topics); got != c.want {
			t.Errorf("%v: %q, want %q", c.topics, got, c.want)
		}
	}
}

// TestSubmitBridgeVerified: the bridge-verified path skips the scripts and
// nothing else. A bad signature passes it (the engine then answers
// unknown-topic, past every host stage) and fails Submit; a merkle root the
// chain does not commit to and outputs above inputs are refused on both.
func TestSubmitBridgeVerified(t *testing.T) {
	f := testutil.NewFixture(t, 4)
	p, m := newPipeline(t, f)
	bad := f.Spend(t, 0)
	bad.Inputs[0].UnlockingScript = f.Spend(t, 1).Inputs[0].UnlockingScript
	raw := testutil.BEEF(t, bad)
	if _, err := p.SubmitBridgeVerified(t.Context(), raw, []string{"tm_a"}); KindOf(err) != KindMalformed {
		t.Fatalf("bridge-verified bad script: %v (want past SPV, unknown-topic)", err)
	}
	if _, err := p.Submit(t.Context(), raw, []string{"tm_a"}); KindOf(err) != KindRefused {
		t.Fatalf("plain submit of a bad script: %v", err)
	}
	if got := promtest.ToFloat64(m.Verify.WithLabelValues("refused", "script")); got != 1 {
		t.Fatalf("refused/script %v", got)
	}

	other := testutil.NewFixture(t, 5) // its root is not the header stand-in's
	if _, err := p.SubmitBridgeVerified(t.Context(), testutil.BEEF(t, other.Spend(t, 0)), []string{"tm_a"}); KindOf(err) != KindRefused {
		t.Fatalf("bridge-verified unproven root: %v", err)
	}
	if got := promtest.ToFloat64(m.Verify.WithLabelValues("refused", "merkle")); got != 1 {
		t.Fatalf("refused/merkle %v", got)
	}

	over := transaction.NewTransaction()
	over.AddInputFromTx(f.Src, 2, f.Unlocker())
	over.AddOutput(&transaction.TransactionOutput{Satoshis: 100_001, LockingScript: f.Src.Outputs[2].LockingScript})
	if err := over.Sign(); err != nil {
		t.Fatal(err)
	}
	if _, err := p.SubmitBridgeVerified(t.Context(), testutil.BEEF(t, over), []string{"tm_a"}); KindOf(err) != KindRefused {
		t.Fatalf("bridge-verified outputs above inputs: %v", err)
	}
}

// TestHold: while held, an object is verified and then waits at the
// engine's door (the lock stage); released, it goes on. Hold waits for an
// object inside the engine to leave first.
func TestHold(t *testing.T) {
	f := testutil.NewFixture(t, 9)
	p, m := newPipeline(t, f)
	release := p.Hold()
	done := make(chan error, 1)
	go func() {
		_, err := p.Submit(t.Context(), testutil.BEEF(t, f.Spend(t, 0)), []string{"tm_a"})
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("an object passed the door while held: %v", err)
	case <-time.After(150 * time.Millisecond):
	}
	if got := promtest.ToFloat64(m.Verify.WithLabelValues("ok", "")); got != 1 {
		t.Fatalf("not verified while held: %v", got)
	}
	release()
	release() // a second release does nothing
	if err := <-done; KindOf(err) != KindMalformed {
		t.Fatalf("after release: %v", err)
	}
	// An admission inside the engine holds Hold off until it leaves.
	p.gate.RLock()
	got := make(chan struct{})
	go func() {
		r := p.Hold()
		close(got)
		r()
	}()
	select {
	case <-got:
		t.Fatal("Hold returned with an admission inside")
	case <-time.After(50 * time.Millisecond):
	}
	p.gate.RUnlock()
	<-got
}

// prechecker records how the pipeline calls a topic manager's precheck.
type prechecker struct {
	p      *Pipeline
	calls  int
	raw    []byte
	locked bool
}

func (c *prechecker) Precheck(ctx context.Context) context.Context {
	c.calls++
	c.raw, _ = bmodule.Submission(ctx)
	if v, ok := c.p.topicLocks.Load("tm_a"); ok {
		mu := v.(*sync.Mutex)
		if !mu.TryLock() {
			c.locked = true
		} else {
			mu.Unlock()
		}
	}
	return ctx
}

// A topic's precheck runs once per submission that SPV passed, with the
// submission's bytes and before the topic's lock, and is timed as admit.
func TestPrecheckBeforeTheLock(t *testing.T) {
	f := testutil.NewFixture(t, 9)
	p, m := newPipeline(t, f)
	pc := &prechecker{p: p}
	p.Prechecks = map[string]module.Prechecker{"tm_a": pc}
	p.topicLocks.Store("tm_a", &sync.Mutex{})
	raw := testutil.BEEF(t, f.Spend(t, 0))
	if _, err := p.Submit(t.Context(), raw, []string{"tm_a"}); KindOf(err) != KindMalformed { // unknown-topic, from the engine
		t.Fatalf("err %v", err)
	}
	if pc.calls != 1 || !bytes.Equal(pc.raw, raw) || pc.locked {
		t.Fatalf("precheck: %d calls, its bytes the submission's %v, under the lock %v", pc.calls, bytes.Equal(pc.raw, raw), pc.locked)
	}
	if n := stageCount(t, m, "admit"); n != 1 {
		t.Fatalf("admit observed %d times, want 1", n)
	}
	bad := f.Spend(t, 1)
	bad.Inputs[0].UnlockingScript = f.Spend(t, 2).Inputs[0].UnlockingScript
	if _, err := p.Submit(t.Context(), testutil.BEEF(t, bad), []string{"tm_a"}); KindOf(err) != KindRefused {
		t.Fatalf("bad script: %v", err)
	}
	if pc.calls != 1 {
		t.Fatalf("a refused object was prechecked")
	}
}

type deferral struct{ deferred bool }

func (d deferral) Error() string  { return "app: not yet, reason: detail" }
func (d deferral) Deferred() bool { return d.deferred }

type refusal struct{ refused bool }

func (r refusal) Error() string { return "app: refused, reason: detail" }
func (r refusal) Refused() bool { return r.refused }

// TestEngineFailureKinds: a topic manager's Refusal is a refusal (400), its
// Deferral is pending (503, asked again), any other manager error a host
// error (500), wrapped or not.
func TestEngineFailureKinds(t *testing.T) {
	for _, c := range []struct {
		err  error
		want Kind
	}{
		{refusal{true}, KindRefused},
		{fmt.Errorf("identify: %w", refusal{true}), KindRefused},
		{refusal{false}, KindError},
		{deferral{true}, KindPending},
		{fmt.Errorf("identify: %w", deferral{true}), KindPending},
		{deferral{false}, KindError},
		{&bmodule.Refused{App: "app", Reason: "r"}, KindRefused},
		{&bmodule.Refused{App: "app", Reason: "r", NotYet: true}, KindPending},
		{errors.New("storage read failed"), KindError},
		{engine.ErrUnknownTopic, KindMalformed},
		{context.DeadlineExceeded, KindUnavailable},
	} {
		if got := KindOf(engineFailure(c.err)); got != c.want {
			t.Fatalf("%v: %s, want %s", c.err, got, c.want)
		}
	}
}

// noManager is a topic manager the engine never reaches in these tests: its
// Verifier answers first.
type noManager struct{}

func (noManager) IdentifyAdmissibleOutputs(context.Context, *transaction.Beef, *chainhash.Hash, []uint32) (overlay.AdmittanceInstructions, error) {
	return overlay.AdmittanceInstructions{}, errors.New("the verifier should have answered first")
}
func (noManager) IdentifyNeededInputs(context.Context, *transaction.Beef, *chainhash.Hash) ([]*transaction.Outpoint, error) {
	return nil, nil
}
func (noManager) GetDocumentation() string       { return "" }
func (noManager) GetMetaData() *overlay.MetaData { return &overlay.MetaData{} }

// The engine's Verifier (a caller that did not come through Submit: GASP,
// an in-process caller) gives "no verdict now" a Kind the sender and
// catch-up retry, and keeps a refusal a refusal, through go-overlay-services
// and engineFailure.
func TestEngineVerifierKinds(t *testing.T) {
	f := testutil.NewFixture(t, 9)
	p, _ := newPipeline(t, f)
	p.Engine = engine.NewEngine(&engine.Config{ChainTracker: p.Tracker, Managers: map[string]engine.TopicManager{"tm_a": noManager{}}})
	p.Engine.Verifier = p.EngineVerifier
	bad := f.Spend(t, 1)
	bad.Inputs[0].UnlockingScript = f.Spend(t, 2).Inputs[0].UnlockingScript
	behind := testutil.NewHeaders(testutil.SourceHeight-1, nil)
	t.Cleanup(behind.Close)
	for _, c := range []struct {
		name    string
		tracker string
		tx      *transaction.Transaction
		want    Kind
	}{
		{"a bad script", "", bad, KindRefused},
		{"a block the source has not taken", behind.URL, f.Spend(t, 0), KindUnavailable},
		{"the source down", "http://127.0.0.1:1", f.Spend(t, 0), KindUnavailable},
	} {
		if c.tracker != "" {
			p.Tracker = tracker.NewBridge(c.tracker)
		}
		err := p.EngineVerifier(t.Context(), c.tx, c.tx.TxID())
		if KindOf(err) != c.want {
			t.Fatalf("%s: verifier %v, want %s", c.name, err, c.want)
		}
		beef, err := c.tx.BEEF()
		if err != nil {
			t.Fatal(err)
		}
		b, _, txid, err := transaction.ParseBeef(beef)
		if err != nil {
			t.Fatal(err)
		}
		_, err = p.Engine.SubmitParsedBeef(t.Context(), b, txid, []string{"tm_a"}, beef, nil, engine.SubmitModeCurrent, nil)
		if got := KindOf(engineFailure(err)); got != c.want {
			t.Fatalf("%s: through the engine %v (%s), want %s", c.name, err, got, c.want)
		}
	}
}

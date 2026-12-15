// Package pipeline is one BRC-22 submission through the host: parse, SPV
// with overlay-bridge pkg/spv, the fee floor, then the engine's admission
// (topic managers, the BEEF blob, the index rows), each stage timed and each
// object's work counted.
//
// Verification runs here, before the engine, on the raw bytes, and the engine
// is told so through the context: its Verifier (Engine.Verifier, in
// go-overlay-services from v1.3.10, and for GASP graph validation from v1.3.11)
// accepts a transaction this pipeline already verified
// and verifies anything else itself, with the same verifier. There is one Go
// verifier in the stack and it runs once per object.
//
// An object the bridge on this machine already verified (its SPV marker
// accepted by the HTTP layer, internal/bridgetrust) comes in through
// SubmitBridgeVerified: the same verification minus the scripts. Everything
// else, GASP catch-up and ordered replay included, comes in through Submit
// and is verified in full.
package pipeline

import (
	"context"
	"errors"
	"fmt"
	bmodule "github.com/lightwebinc/bcommon/module"
	"log/slog"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/go-overlay-services/pkg/core/engine"
	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/overlay"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/transaction/chaintracker"
	"github.com/lightwebinc/overlay-bridge/pkg/spv"

	"github.com/lightwebinc/overlay-engine/internal/metrics"
	"github.com/lightwebinc/overlay-engine/internal/safe"
	"github.com/lightwebinc/overlay-engine/internal/tracker"
	"github.com/lightwebinc/overlay-engine/pkg/module"
	"github.com/lightwebinc/overlay-engine/pkg/store"
)

// Kind classifies a failed submission; the HTTP layer maps it to a status.
type Kind string

// Kinds, matching the overlay_go_submits_total result labels.
const (
	KindMalformed   Kind = metrics.ResultMalformed
	KindRefused     Kind = metrics.ResultRefused
	KindUnavailable Kind = metrics.ResultUnavailable
	KindPending     Kind = metrics.ResultPending
	KindError       Kind = metrics.ResultError
)

// Error is a failed submission.
type Error struct {
	Kind Kind
	Err  error
}

func (e *Error) Error() string { return string(e.Kind) + ": " + e.Err.Error() }
func (e *Error) Unwrap() error { return e.Err }

func fail(k Kind, err error) error { return &Error{Kind: k, Err: err} }

// engineFailure classifies an error of the engine's part of a submission.
func engineFailure(err error) error {
	var rf module.Refusal
	var df module.Deferral
	var own *Error
	switch {
	case errors.As(err, &own):
		// Classified here already (EngineVerifier): keep it.
		return err
	case errors.Is(err, engine.ErrUnknownTopic):
		return fail(KindMalformed, err)
	case errors.Is(err, context.DeadlineExceeded):
		// Storage could not settle it now; not a verdict on the object.
		return fail(KindUnavailable, err)
	case errors.As(err, &rf) && rf.Refused():
		// A topic manager's verdict on the object (pkg/module Refusal).
		return fail(KindRefused, err)
	case errors.As(err, &df) && df.Deferred():
		// The manager cannot take it yet and may later (pkg/module
		// Deferral): the sender asks again, and so does catch-up.
		return fail(KindPending, err)
	}
	return fail(KindError, err)
}

// KindOf returns the kind of err, KindError for anything unclassified.
func KindOf(err error) Kind {
	var e *Error
	if errors.As(err, &e) {
		return e.Kind
	}
	return KindError
}

// Pipeline submits objects into one engine.
type Pipeline struct {
	Engine  *engine.Engine
	Tracker chaintracker.ChainTracker
	// Network and Finality configure pkg/spv (finality ignore by default).
	Network  spv.Network
	Finality spv.FinalityPolicy
	// VerifyTimeout bounds one verification; zero is pkg/spv's 5 s.
	VerifyTimeout time.Duration
	// MinFeeSatPerKB refuses a subject paying less; 0 measures the fee stage
	// and refuses nothing (the TypeScript engine checks no fee).
	MinFeeSatPerKB uint64
	// CommitTimeout bounds the engine's part of a submission. The engine runs
	// on a context detached from the client's, so a client that hangs up
	// cannot abandon the store writes halfway.
	CommitTimeout time.Duration
	Metrics       *metrics.Metrics
	Log           *slog.Logger
	// Modules names the module that mounts each carried topic: the module
	// label of a submission's stage and admission timings. A topic missing
	// here reads as metrics.ModuleNone.
	Modules map[string]string
	// Prechecks are the topics' managers that decide before the topic's
	// lock (pkg/module Prechecker).
	Prechecks map[string]module.Prechecker
	// Guard recovers a panic in a manager's Precheck (internal/safe); the
	// submission then answers an error.
	Guard *safe.Guard

	topicLocks sync.Map // topic -> *sync.Mutex
	// gate is held shared by every admission from its topic locks to the
	// end of the engine's part, and exclusively by Hold.
	gate sync.RWMutex
	// retired is set by Retire: a reload replaced this pipeline.
	retired atomic.Bool
}

// Retire marks the pipeline replaced by a reload, under its hold: an
// admission that waited at the door then answers unavailable, so its sender
// sends it again to the host that replaced this one. Call it before the
// hold's release.
func (p *Pipeline) Retire() { p.retired.Store(true) }

// Hold stops admissions at the engine's door and returns once every
// admission inside has left it, with the release: what a checkpoint holds
// while it copies the index and the modules' state directories, so the
// copy never splits an admission. Parsing and verification go on; an
// object that reaches the door waits there (the lock stage). Release once.
func (p *Pipeline) Hold() (release func()) {
	p.gate.Lock()
	var once sync.Once
	return func() { once.Do(p.gate.Unlock) }
}

// moduleOf is the module label of a submission: the one module that mounts
// all its topics, metrics.ModuleMulti when they span several, or
// metrics.ModuleNone when none is mounted.
func (p *Pipeline) moduleOf(topics []string) string {
	label := ""
	for _, t := range topics {
		m := p.Modules[t]
		if m == "" {
			m = metrics.ModuleNone
		}
		switch {
		case label == "":
			label = m
		case label != m:
			return metrics.ModuleMulti
		}
	}
	if label == "" {
		return metrics.ModuleNone
	}
	return label
}

// lockTopics takes the topics' locks in sorted order (no deadlock between
// two multi-topic submissions) and returns the release.
func (p *Pipeline) lockTopics(topics []string) func() {
	sorted := append([]string(nil), topics...)
	sort.Strings(sorted)
	held := make([]*sync.Mutex, 0, len(sorted))
	for i, t := range sorted {
		if i > 0 && sorted[i-1] == t {
			continue
		}
		v, _ := p.topicLocks.LoadOrStore(t, &sync.Mutex{})
		mu := v.(*sync.Mutex)
		mu.Lock()
		held = append(held, mu)
	}
	return func() {
		for i := len(held) - 1; i >= 0; i-- {
			held[i].Unlock()
		}
	}
}

type verifiedKey struct{}

// Submit runs one object through the host, verified in full. topics must
// already be validated against the carried set.
func (p *Pipeline) Submit(ctx context.Context, raw []byte, topics []string) (overlay.Steak, error) {
	return p.run(ctx, raw, topics, false)
}

// SubmitBridgeVerified is Submit for an object whose overlay-bridge SPV
// marker the HTTP layer accepted (internal/bridgetrust: trust on, loopback,
// the HMAC over these bytes checks). SPV runs every check but the scripts:
// the bridge ran pkg/spv, this host's verifier, over the same bytes. Nothing
// but POST /submit calls it.
func (p *Pipeline) SubmitBridgeVerified(ctx context.Context, raw []byte, topics []string) (overlay.Steak, error) {
	return p.run(ctx, raw, topics, true)
}

func (p *Pipeline) run(ctx context.Context, raw []byte, topics []string, skipScripts bool) (overlay.Steak, error) {
	start := time.Now()
	ctx, st := metrics.WithStages(ctx)
	steak, err := p.submit(ctx, st, raw, topics, skipScripts)
	result := metrics.ResultOK
	if err != nil {
		result = string(KindOf(err))
	}
	module := p.moduleOf(topics)
	p.Metrics.Submits.WithLabelValues(result).Inc()
	p.Metrics.Admission.WithLabelValues(result, module).Observe(time.Since(start).Seconds())
	p.Metrics.ObserveStages(st, module)
	return steak, err
}

func (p *Pipeline) submit(ctx context.Context, st *metrics.Stages, raw []byte, topics []string, skipScripts bool) (overlay.Steak, error) {
	// Parse.
	t0 := time.Now()
	beef, tx, txid, err := transaction.ParseBeef(raw)
	st.Add(metrics.StageParse, time.Since(t0))
	if err != nil {
		return nil, fail(KindMalformed, fmt.Errorf("BEEF: %w", err))
	}
	if tx == nil || txid == nil {
		return nil, fail(KindMalformed, errors.New("BEEF names no subject transaction"))
	}
	linked := beef.FindAtomicTransactionByHash(txid)
	if linked == nil {
		linked = tx
	}

	// SPV: merkle roots and the tip are what the tracker answered; the rest
	// is scripts, amounts and structure (pkg/spv's own parse of the bytes
	// included, see docs/metrics.md). With skipScripts the interpreter is
	// left out and everything else runs.
	vd := p.verify(ctx, raw, skipScripts)
	merkle := vd.tracked
	scripts := vd.Duration - merkle
	if scripts < 0 {
		scripts = 0
	}
	st.Add(metrics.StageMerkle, merkle)
	st.Add(metrics.StageScripts, scripts)
	p.Metrics.ObjectTransactions.Observe(float64(vd.Transactions))
	p.Metrics.ObjectInputs.Observe(float64(vd.Scripts))
	p.Metrics.ObjectDepth.Observe(float64(ancestorDepth(linked)))
	switch vd.Result {
	case spv.ResultRefused:
		return nil, fail(KindRefused, fmt.Errorf("SPV refused (%s): %w", vd.Reason, vd.Err))
	case spv.ResultError:
		return nil, fail(KindUnavailable, fmt.Errorf("SPV reached no verdict (%s): %w", vd.Reason, vd.Err))
	}

	// Fee.
	t0 = time.Now()
	ferr := p.checkFee(linked)
	st.Add(metrics.StageFee, time.Since(t0))
	if ferr != nil {
		return nil, fail(KindRefused, ferr)
	}

	// Engine: topic managers, blob, index rows. Detached from the client.
	timeout := p.CommitTimeout
	if timeout <= 0 {
		timeout = 60 * time.Second
	}
	ectx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
	defer cancel()
	ectx = context.WithValue(ectx, verifiedKey{}, beef)
	// A topic manager that decides on the wire form (bsecret) reads the
	// submission's bytes as they arrived (bcommon module.WithSubmission);
	// the engine hands it a parsed BEEF merged with what the host holds.
	ectx = bmodule.WithSubmission(ectx, raw)
	// A manager whose verdict reads nothing the topic holds decides here,
	// outside the lock, and finishes under it (the admit stage counts both).
	if len(p.Prechecks) > 0 {
		t0 = time.Now()
		for _, t := range topics {
			if pc := p.Prechecks[t]; pc != nil {
				if err := p.Guard.Do(p.moduleOf([]string{t}), "precheck", func() { ectx = pc.Precheck(ectx) }); err != nil {
					return nil, fail(KindError, err)
				}
			}
		}
		st.Add(metrics.StageAdmit, time.Since(t0))
	}
	// One admission at a time per topic: the engine's ordinary path reads
	// the inputs' rows, marks them spent and inserts the new rows as
	// separate store calls, so two admissions on one topic must not
	// interleave. Verification above stays parallel.
	t0 = time.Now()
	p.gate.RLock()
	defer p.gate.RUnlock()
	if p.retired.Load() {
		// A reload replaced this pipeline while the object waited at its
		// door: not a verdict, send it again (to the host now serving).
		return nil, fail(KindUnavailable, errors.New("the host was reloaded while this submission waited; send it again"))
	}
	unlock := p.lockTopics(topics)
	st.Add(metrics.StageLock, time.Since(t0))
	defer unlock()
	// Which topics already hold this transaction: the engine answers a
	// duplicate with empty arrays (as the TypeScript host does), which is
	// counted as a duplicate, never as an admission. The engine asks the
	// same question next, under the same lock: each answer is left for it
	// (pkg/store memo.go), so the index is read once per topic.
	ectx = store.WithAppliedMemo(ectx)
	applied := map[string]bool{}
	for _, t := range topics {
		if p.Engine.Storage == nil {
			break
		}
		ok, aerr := p.Engine.Storage.DoesAppliedTransactionExist(ectx, &overlay.AppliedTransaction{Txid: txid, Topic: t})
		if aerr != nil {
			continue
		}
		applied[t] = ok
		store.RememberApplied(ectx, *txid, t, ok)
	}
	// Modules are handed Atomic BEEF (pkg/module's contract); a submission
	// in plain BEEF is re-framed around its subject once, here.
	atomic := raw
	if !isAtomicBEEF(raw) {
		if atomic, err = beef.AtomicBytes(txid); err != nil {
			return nil, fail(KindMalformed, fmt.Errorf("atomic BEEF: %w", err))
		}
	}
	steak, err := p.Engine.SubmitParsedBeef(ectx, beef, txid, topics, atomic, nil, engine.SubmitModeCurrent, nil)
	if err != nil {
		return nil, engineFailure(err)
	}
	for _, t := range topics {
		p.Metrics.TopicSubmits.WithLabelValues(t).Inc()
		if applied[t] {
			p.Metrics.Duplicates.WithLabelValues(t).Inc()
		}
	}
	for t, ai := range steak {
		if ai != nil && len(ai.OutputsToAdmit) > 0 && !applied[t] {
			p.Metrics.Admissions.WithLabelValues(t).Add(float64(len(ai.OutputsToAdmit)))
		}
	}
	return steak, nil
}

type verdict struct {
	spv.Verdict
	tracked time.Duration
}

func (p *Pipeline) verify(ctx context.Context, raw []byte, skipScripts bool) verdict {
	tt := &tracker.Timed{Inner: p.Tracker}
	v := spv.Verifier{Tracker: tt, Network: p.Network, Finality: p.Finality, Timeout: p.VerifyTimeout, SkipScripts: skipScripts}
	vd := v.Verify(ctx, raw)
	p.Metrics.Verify.WithLabelValues(string(vd.Result), string(vd.Reason)).Inc()
	return verdict{Verdict: vd, tracked: tt.Spent()}
}

// EngineVerifier is the engine's Verifier. It accepts a subject this
// pipeline verified (the same parsed BEEF travels in the context) and
// verifies anything else in full with pkg/spv, so a submission that reaches
// the engine some other way (GASP, a future in-process caller) is never
// admitted unverified.
func (p *Pipeline) EngineVerifier(ctx context.Context, tx *transaction.Transaction, txid *chainhash.Hash) error {
	if b, ok := ctx.Value(verifiedKey{}).(*transaction.Beef); ok && b != nil && txid != nil {
		if _, in := b.Transactions[*txid]; in {
			return nil
		}
	}
	raw, err := tx.BEEF()
	if err != nil {
		return fail(KindMalformed, fmt.Errorf("verify: rebuild BEEF: %w", err))
	}
	// The error carries its Kind through the engine (go-overlay-services
	// returns the Verifier's error as it is, engineFailure keeps the Kind),
	// so "no verdict now" (the tracker, a block the header source has not
	// taken yet, the deadline) is answered 503 and retried by the sender and
	// by catch-up, never counted as a refusal of the object.
	vd := p.verify(ctx, raw, false)
	switch vd.Result {
	case spv.ResultOK:
		return nil
	case spv.ResultRefused:
		return fail(KindRefused, fmt.Errorf("verify: %s (%s): %w", vd.Result, vd.Reason, vd.Err))
	}
	return fail(KindUnavailable, fmt.Errorf("verify: %s (%s): %w", vd.Result, vd.Reason, vd.Err))
}

func (p *Pipeline) checkFee(tx *transaction.Transaction) error {
	fee, err := tx.GetFee()
	if p.MinFeeSatPerKB == 0 {
		return nil // measured above, never refused
	}
	if err != nil {
		return fmt.Errorf("fee: %w", err)
	}
	size := uint64(tx.Size()) //nolint:gosec // a size is never negative
	if fee*1000 < p.MinFeeSatPerKB*size {
		return fmt.Errorf("fee %d sat for %d bytes is below %d sat/kB", fee, size, p.MinFeeSatPerKB)
	}
	return nil
}

// ancestorDepth is the longest chain of unproven ancestors below tx that the
// object carries (0: every input's source is proven or absent).
func ancestorDepth(tx *transaction.Transaction) int {
	memo := map[*transaction.Transaction]int{}
	var walk func(t *transaction.Transaction, guard int) int
	walk = func(t *transaction.Transaction, guard int) int {
		if d, ok := memo[t]; ok {
			return d
		}
		if guard > 10_000 {
			return 0 // a cycle cannot be built from hashes; this is belt and braces
		}
		best := 0
		for _, in := range t.Inputs {
			src := in.SourceTransaction
			if src == nil || src.MerklePath != nil {
				continue
			}
			if d := 1 + walk(src, guard+1); d > best {
				best = d
			}
		}
		memo[t] = best
		return best
	}
	return walk(tx, 0)
}

// isAtomicBEEF reports the BRC-95 prefix.
func isAtomicBEEF(raw []byte) bool {
	return len(raw) >= 4 && raw[0] == 0x01 && raw[1] == 0x01 && raw[2] == 0x01 && raw[3] == 0x01
}

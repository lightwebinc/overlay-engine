// Package pipeline is one BRC-22 submission through the host: parse, SPV
// with overlay-bridge pkg/spv, the fee floor, then the engine's admission
// (topic managers, payloads, the overlay-admission-v1 commit), each stage
// timed for R1 and each object's work counted for R2.
//
// Verification runs here, before the engine, on the raw bytes, and the engine
// is told so through the context: its Verifier (the fork's one patch, see
// third_party/FORK.md) accepts a transaction this pipeline already verified
// and verifies anything else itself, with the same verifier. There is one Go
// verifier in the stack and it runs once per object.
package pipeline

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sort"
	"sync"
	"time"

	"github.com/bsv-blockchain/go-overlay-services/pkg/core/engine"
	"github.com/bsv-blockchain/go-overlay-services/pkg/storage/mongodb"
	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/overlay"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/transaction/chaintracker"
	"github.com/lightwebinc/overlay-bridge/pkg/spv"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/lightwebinc/overlay-engine/internal/metrics"
	"github.com/lightwebinc/overlay-engine/internal/tracker"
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
	// Network and Finality configure pkg/spv (ruling R-g: finality ignore).
	Network  spv.Network
	Finality spv.FinalityPolicy
	// VerifyTimeout bounds one verification; zero is pkg/spv's 5 s.
	VerifyTimeout time.Duration
	// MinFeeSatPerKB refuses a subject paying less; 0 measures the fee stage
	// and refuses nothing (the TypeScript engine checks no fee).
	MinFeeSatPerKB uint64
	// CommitTimeout bounds the engine's part of a submission. The engine runs
	// on a context detached from the client's, so a client that hangs up
	// cannot abandon a commit halfway (persistence-v1: a cancelled context is
	// an error, never an abort).
	CommitTimeout time.Duration
	Metrics       *metrics.Metrics
	Log           *slog.Logger

	topicLocks sync.Map // topic -> *sync.Mutex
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

// maxConflictRetries bounds fresh submissions after a fence conflict.
const maxConflictRetries = 8

// Submit runs one object through the host. topics must already be validated
// against the carried set.
func (p *Pipeline) Submit(ctx context.Context, raw []byte, topics []string) (overlay.Steak, error) {
	start := time.Now()
	ctx, st := metrics.WithStages(ctx)
	steak, err := p.submit(ctx, st, raw, topics)
	result := metrics.ResultOK
	if err != nil {
		result = string(KindOf(err))
	}
	p.Metrics.Submits.WithLabelValues(result).Inc()
	p.Metrics.Admission.WithLabelValues(result).Observe(time.Since(start).Seconds())
	p.Metrics.ObserveStages(st)
	return steak, err
}

func (p *Pipeline) submit(ctx context.Context, st *metrics.Stages, raw []byte, topics []string) (overlay.Steak, error) {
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
	// included, see docs/metrics.md).
	vd := p.verify(ctx, raw)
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

	// Engine: topic managers, payloads, commit. Detached from the client.
	timeout := p.CommitTimeout
	if timeout <= 0 {
		timeout = 60 * time.Second
	}
	ectx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
	defer cancel()
	ectx = context.WithValue(ectx, verifiedKey{}, beef)
	// One admission at a time per topic. Each commit compare-and-swaps the
	// topic's history fence, so two concurrent admissions on one topic
	// cannot both commit: measured, three of four concurrent submits failed
	// with a fence conflict or a WriteConflict that exhausted the store's
	// own retry budget. Verification above stays parallel; only the engine's
	// part, which the fence serializes anyway, waits here.
	unlock := p.lockTopics(topics)
	defer unlock()
	admit := func() (overlay.Steak, error) {
		for attempt := 1; ; attempt++ {
			steak, err := p.Engine.SubmitParsedBeef(ectx, beef, txid, topics, raw, nil, engine.SubmitModeCurrent, nil)
			// A conflict is a plan whose topic history fence went stale
			// (another writer committed on the topic first). The store has
			// fenced the attempt aborted, so a fresh submission, which re-reads
			// the fence and builds a new plan under the same operation key, is
			// what persistence-v1 permits.
			if !errors.Is(err, mongodb.ErrConflict) || attempt >= maxConflictRetries {
				return steak, err
			}
			p.Metrics.Conflicts.Inc()
			select {
			case <-ectx.Done():
				return nil, ectx.Err()
			case <-time.After(time.Duration(attempt*attempt) * time.Millisecond * time.Duration(1+rand.IntN(4))):
			}
		}
	}
	// Which topics already hold this transaction. The admission path answers
	// a duplicate with its ORIGINAL receipt (an idempotent retry, by
	// persistence-v1), not the empty STEAK the TypeScript engine returns, so
	// without this a duplicate would be counted as a second admission.
	applied := map[string]bool{}
	for _, t := range topics {
		if p.Engine.Storage == nil {
			break
		}
		if ok, aerr := p.Engine.Storage.DoesAppliedTransactionExist(ectx, &overlay.AppliedTransaction{Txid: txid, Topic: t}); aerr == nil && ok {
			applied[t] = true
		}
	}
	steak, err := admit()
	if errors.Is(err, engine.ErrAdmissionPending) {
		saved, retry, rerr := p.recoverPending(ectx, txid, topics)
		switch {
		case rerr != nil:
			p.Log.Info("pending admission not yet recoverable", "txid", txid.String(), "err", rerr)
		case retry:
			steak, err = admit()
		default:
			steak, err = saved, nil
		}
	}
	if err != nil {
		switch {
		case errors.Is(err, engine.ErrAdmissionPending):
			return nil, fail(KindPending, err)
		case errors.Is(err, engine.ErrUnknownTopic):
			return nil, fail(KindMalformed, err)
		case errors.Is(err, mongodb.ErrConflict), mongo.IsNetworkError(err), mongo.IsTimeout(err),
			errors.Is(err, context.DeadlineExceeded):
			// Storage could not settle it now; not a verdict on the object.
			return nil, fail(KindUnavailable, err)
		}
		return nil, fail(KindError, err)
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

func (p *Pipeline) verify(ctx context.Context, raw []byte) verdict {
	tt := &tracker.Timed{Inner: p.Tracker}
	v := spv.Verifier{Tracker: tt, Network: p.Network, Finality: p.Finality, Timeout: p.VerifyTimeout}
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
		return fmt.Errorf("verify: rebuild BEEF: %w", err)
	}
	vd := p.verify(ctx, raw)
	if vd.Result != spv.ResultOK {
		return fmt.Errorf("verify: %s (%s): %w", vd.Result, vd.Reason, vd.Err)
	}
	return nil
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

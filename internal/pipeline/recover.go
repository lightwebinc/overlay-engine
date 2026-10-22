package pipeline

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strconv"

	"github.com/bsv-blockchain/go-overlay-services/pkg/core/engine"
	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/overlay"
)

// Recovery of an unresolved admission (persistence-v1: "a pending result is
// not an acknowledgement ... the provider recovers any persisted unresolved
// attempt for that operation, including after a lost response or restart").
//
// Measured on v1.3.8: after mongod dies mid-commit, the operation stays
// "pending" and every resubmission answers pending again, because the
// MongoDB store fences an expired attempt only inside ReconcileAdmission and
// the engine never calls it. The host does: it derives the operation key the
// engine used, asks the store to reconcile it (nil attempt: recover by key),
// and acts on the answer. Committed: the saved receipt is the answer.
// Aborted: a fresh body is now permitted, so the object is submitted again.
// Still pending (its lease has not expired): 503, retry later.

// OperationKey mirrors the engine's private admissionOperationID and the
// identity buildAdmissionPlan hashes (pkg/core/engine/admission_submit.go at
// v1.3.8), for a live-mode submission with no off-chain values. The
// integration test proves it by reconciling a committed admission with it.
func OperationKey(scope engine.StorageScope, txid *chainhash.Hash, topics []string) (engine.AdmissionOperationKey, error) {
	seen := map[string]bool{}
	var deduped []string
	var ats []engine.AdmissionTopic
	for _, t := range topics {
		if seen[t] {
			continue
		}
		seen[t] = true
		deduped = append(deduped, t)
		ats = append(ats, engine.AdmissionTopic{Topic: t, PolicyID: t})
	}
	id := hex.EncodeToString(txid[:])
	ctxDigest := sha256.Sum256(nil)
	digest, err := engine.AdmissionSemanticDigest(engine.AdmissionIdentity{
		Scope: scope, TxID: id, Mode: engine.AdmissionModeLive,
		ContextDigest: hex.EncodeToString(ctxDigest[:]), Topics: ats,
	})
	if err != nil {
		return engine.AdmissionOperationKey{}, err
	}
	sort.Strings(deduped)
	sum := sha256.New()
	frame := func(w io.Writer, f string) { _, _ = io.WriteString(w, strconv.Itoa(len(f))+":"+f) }
	frame(sum, "overlay-admission-operation-id-v1")
	frame(sum, string(engine.AdmissionModeLive))
	frame(sum, id)
	for _, t := range deduped {
		frame(sum, t)
	}
	return engine.AdmissionOperationKey{Scope: scope, OperationID: hex.EncodeToString(sum.Sum(nil)), SemanticDigest: digest}, nil
}

// errStillPending: the attempt is unresolved and its lease has not expired.
var errStillPending = errors.New("admission still pending; its lease has not expired")

// recoverPending reconciles a pending admission. It returns the saved STEAK
// (committed), retry=true (the attempt was aborted, submit afresh), or an
// error (still pending, or the store failed).
func (p *Pipeline) recoverPending(ctx context.Context, txid *chainhash.Hash, topics []string) (steak overlay.Steak, retry bool, err error) {
	adm := engine.GetAdmissionStorage(p.Engine.Storage)
	scoped, ok := p.Engine.Storage.(interface{ Scope() engine.StorageScope })
	if adm == nil || !ok {
		return nil, false, errors.New("recover: storage has no admission capability")
	}
	key, err := OperationKey(scoped.Scope(), txid, topics)
	if err != nil {
		return nil, false, err
	}
	res, err := adm.ReconcileAdmission(ctx, key, nil)
	if err != nil {
		return nil, false, err
	}
	p.Metrics.Recoveries.WithLabelValues(string(res.State)).Inc()
	switch res.State {
	case engine.AdmissionCommitStateCommitted:
		if res.Receipt == nil {
			return nil, false, errors.New("recover: committed without a receipt")
		}
		var saved overlay.Steak
		if err := json.Unmarshal([]byte(res.Receipt.Steak), &saved); err != nil {
			return nil, false, fmt.Errorf("recover: saved STEAK: %w", err)
		}
		return saved, false, nil
	case engine.AdmissionCommitStateAborted:
		return nil, true, nil
	case engine.AdmissionCommitStatePending:
		return nil, false, errStillPending
	}
	return nil, false, fmt.Errorf("recover: reconcile answered %s", res.State)
}

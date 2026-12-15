package catchup

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"sort"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/overlay"
	"github.com/bsv-blockchain/go-sdk/overlay/lookup"
	"github.com/bsv-blockchain/go-sdk/util"
	bmodule "github.com/lightwebinc/bcommon/module"

	"github.com/lightwebinc/overlay-engine/internal/pipeline"
	"github.com/lightwebinc/overlay-engine/internal/safe"
)

// Ordered replay. The chain applications' topics are never
// carried by GASP (ReplayOnly): their specifications join a host by replay,
// each token in a BEEF with its parent, in chain order, and never by an
// unordered synchronization of unspent outputs. Their modules repair this
// host's gaps instead, as bcommon module.Replayer: on the same schedule as
// the GASP pulls (start, every interval, after a shed burst), for each such
// topic and each peer, the syncer asks the topic's module for the objects
// to submit, the module asking the peer's lookup service (POST /lookup) the
// application's own free questions, and submits each through the pipeline
// as an object off the lane, in the module's order and never one whose
// After was not admitted. A walk may span calls and rounds; its cursor is
// kept in memory, per topic and peer.

// replaySkipFor is how long an object that failed in five walks is not
// submitted again (its cost is failCost a failure, skipAfter in all).
const replaySkipFor = time.Hour

// maxReplayCalls bounds the calls of one walk in one round, for a replayer
// that never says it is done.
const maxReplayCalls = 10_000

// walkState is one topic and peer's walk between rounds.
type walkState struct {
	cursor any
	gaps   int
	lastOK time.Time
}

// replayTopics are the topics replay repairs, sorted.
func (s *Syncer) replayTopics() []string {
	out := make([]string, 0, len(s.o.Replay))
	for t := range s.o.Replay {
		out = append(out, t)
	}
	sort.Strings(out)
	return out
}

func (s *Syncer) walk(topic, peer string) *walkState {
	s.mu.Lock()
	defer s.mu.Unlock()
	p := pair{topic, peer}
	w := s.walks[p]
	if w == nil {
		w = &walkState{}
		s.walks[p] = w
	}
	return w
}

// Replay is one topic's ordered replay from one peer in a round: the
// module's replayer called until its walk is done or the round's question
// budget (ReplayRoundQuestions) is spent, each answer's objects submitted in
// order.
func (s *Syncer) Replay(ctx context.Context, topic, peer string) Tally {
	return s.replay(ctx, topic, peer, s.o.Client)
}

// replay is Replay asking the peer through client (a round's, which keeps
// its budget).
func (s *Syncer) replay(ctx context.Context, topic, peer string, client util.HTTPClient) (tally Tally) {
	tally = newTally()
	tally.Pulls = 1
	start := time.Now()
	result := "ok"
	st := s.walk(topic, peer)
	r := s.o.Replay[topic]
	ask, peerFailed := s.asker(peer, client)
	undecided := false
	gapsNow := 0
	defer func() {
		if v := recover(); v != nil {
			// Outside an object's admission. The walk's cursor stays where
			// its last answer left it (it moves with each answer), so the
			// next round goes on from there.
			_ = s.o.Guard.Report(safe.Host, "replay", v, "topic", topic, "peer", peer)
			result = "error"
		}
		tally.Results[result]++
		s.o.Metrics.ReplayRounds.WithLabelValues(peer, result).Inc()
		s.o.Metrics.ReplayRound.Observe(time.Since(start).Seconds())
		if result == "ok" {
			s.mu.Lock()
			st.lastOK = time.Now()
			s.mu.Unlock()
		}
	}()
	asked := 0
	for calls := 0; ; calls++ {
		if ctx.Err() != nil || calls >= maxReplayCalls {
			result = "incomplete"
			return tally
		}
		ans, err := r.Replay(ctx, &bmodule.ReplayRequest{Topic: topic, Peer: peer, Ask: ask, Cursor: st.cursor,
			MaxQuestions: s.o.ReplayQuestions, MaxObjects: s.o.ReplayObjects,
			Applied: func(ctx context.Context, txid chainhash.Hash) (bool, error) {
				return s.o.Store.DoesAppliedTransactionExist(ctx, &overlay.AppliedTransaction{Txid: &txid, Topic: topic})
			}})
		switch {
		case errors.Is(err, bmodule.ErrNoReplay):
			return tally
		case err != nil && *peerFailed:
			result = "peer-error"
			s.o.Log.Warn("replay: the peer did not answer", "topic", topic, "peer", peer, "err", err)
			return tally
		case err != nil:
			result = "error"
			s.o.Log.Warn("replay: the replayer failed", "topic", topic, "peer", peer, "err", err)
			return tally
		}
		asked += ans.Questions
		gapsNow += ans.Gaps
		tally.Missing += len(ans.Objects)
		if s.submitReplay(ctx, topic, peer, ans.Objects, &tally) {
			undecided = true
		}
		for _, n := range ans.Notes {
			s.o.Log.Info("replay: not answered now", "topic", topic, "peer", peer, "note", n)
		}
		if ans.Done {
			s.mu.Lock()
			st.cursor = nil
			total := st.gaps + gapsNow
			st.gaps = 0
			s.mu.Unlock()
			s.o.Metrics.ReplayGaps.WithLabelValues(topic, peer).Set(float64(total))
			if undecided {
				result = "incomplete"
			}
			return tally
		}
		s.mu.Lock()
		st.cursor = ans.Cursor
		s.mu.Unlock()
		if ans.Questions == 0 && len(ans.Objects) == 0 {
			result = "error"
			s.o.Log.Warn("replay: the replayer made no progress and is not done", "topic", topic, "peer", peer)
			return tally
		}
		if asked >= s.o.ReplayRoundQuestions {
			s.mu.Lock()
			st.gaps += gapsNow
			s.mu.Unlock()
			result = "incomplete"
			return tally
		}
	}
}

// submitReplay submits one answer's objects in order, each only once what
// it needs first (After) was admitted or found applied, and reports whether
// any got no verdict.
func (s *Syncer) submitReplay(ctx context.Context, topic, peer string, objects []bmodule.ReplayObject, tally *Tally) (undecided bool) {
	ok := map[chainhash.Hash]bool{}
	for _, o := range objects {
		key := attemptKey{peer: peer, topic: topic, txid: o.Txid}
		var oc outcome
		var err error
		switch {
		case s.skipping(key):
			oc = skipped
		case slices.ContainsFunc(o.After, func(h chainhash.Hash) bool { return !ok[h] }):
			oc, err = waiting, errors.New("an object it needs first was not admitted")
		default:
			oc, err = s.admitReplay(ctx, topic, o)
		}
		if oc != skipped {
			oc = s.accountReplay(key, o, oc, err)
		}
		if oc == admitted || oc == duplicate {
			ok[o.Txid] = true
		}
		if !oc.decided() {
			undecided = true
		}
		kind := o.Kind
		if kind == "" {
			kind = "object"
		}
		s.o.Metrics.ReplayObjects.WithLabelValues(topic, kind, string(oc)).Inc()
		tally.Objects[string(oc)]++
	}
	return undecided
}

// admitReplay submits one object through the pipeline.
// A panic on the way is the object's failure, recovered here so that
// accountReplay counts the attempt (as admit does).
func (s *Syncer) admitReplay(ctx context.Context, topic string, o bmodule.ReplayObject) (oc outcome, err error) {
	defer func() {
		if v := recover(); v != nil {
			oc, err = failed, s.o.Guard.Report(safe.Host, "replay", v, "topic", topic, "txid", o.Txid.String())
		}
	}()
	if err := s.o.Gate.Wait(ctx, "replay"); err != nil {
		return retry, err
	}
	steak, err := s.o.Submit.Submit(ctx, o.BEEF, []string{topic})
	if err != nil {
		switch pipeline.KindOf(err) {
		case pipeline.KindRefused, pipeline.KindMalformed:
			return refused, err
		case pipeline.KindUnavailable, pipeline.KindPending:
			return retry, err
		}
		return failed, err
	}
	if ai := steak[topic]; ai != nil && len(ai.OutputsToAdmit) > 0 {
		return admitted, nil
	}
	txid := o.Txid
	if applied, err := s.o.Store.DoesAppliedTransactionExist(ctx, &overlay.AppliedTransaction{Txid: &txid, Topic: topic}); err == nil && applied {
		return duplicate, nil
	}
	return refused, errors.New("the topic manager admitted none of its outputs")
}

// skipping reports whether an object is in its cool-down after failing in
// five walks.
func (s *Syncer) skipping(key attemptKey) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	until, ok := s.skipUntil[key]
	if ok && time.Now().After(until) {
		delete(s.skipUntil, key)
		return false
	}
	return ok
}

// accountReplay keeps an object's attempts: a decided one is forgotten; one
// that failed (or got no verdict) too often is not submitted again for
// replaySkipFor.
func (s *Syncer) accountReplay(key attemptKey, o bmodule.ReplayObject, oc outcome, err error) outcome {
	s.mu.Lock()
	if oc.decided() {
		delete(s.attempts, key)
		s.mu.Unlock()
		return oc
	}
	cost := 1
	if oc == failed {
		cost = failCost
	}
	s.attempts[key] += cost
	skip := s.attempts[key] >= skipAfter
	if skip {
		delete(s.attempts, key)
		if len(s.skipUntil) > 100_000 {
			clear(s.skipUntil)
		}
		s.skipUntil[key] = time.Now().Add(replaySkipFor)
	}
	if len(s.attempts) > 100_000 {
		clear(s.attempts)
	}
	s.mu.Unlock()
	if skip {
		s.o.Log.Warn("replay: object not submitted for an hour after failing in five walks", "topic", key.topic, "peer", key.peer, "txid", key.txid.String(), "kind", o.Kind, "err", err)
		return oc
	}
	s.o.Log.Info("replay: object not caught up this round", "topic", key.topic, "peer", key.peer, "txid", key.txid.String(), "kind", o.Kind, "result", string(oc), "err", err)
	return oc
}

// asker asks the peer's lookup service (POST /lookup, the TypeScript
// host's route and shape) one question; failed reports whether a call did
// not reach an answer from the peer.
func (s *Syncer) asker(peer string, client util.HTTPClient) (bmodule.Ask, *bool) {
	failed := false
	ask := func(ctx context.Context, q *lookup.LookupQuestion) (*lookup.LookupAnswer, error) {
		body, err := json.Marshal(struct {
			Service string          `json:"service"`
			Query   json.RawMessage `json:"query"`
		}{q.Service, q.Query})
		if err != nil {
			return nil, err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, peer+"/lookup", bytes.NewReader(body))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", "application/json")
		req.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(body)), nil }
		resp, err := client.Do(req)
		if err != nil {
			failed = true
			return nil, err
		}
		defer func() { _ = resp.Body.Close() }()
		raw, err := io.ReadAll(resp.Body)
		if err != nil {
			failed = true
			return nil, err
		}
		switch {
		case resp.StatusCode == http.StatusOK:
			ans, err := ParseLookupAnswer(raw)
			if err != nil {
				failed = true
				return nil, fmt.Errorf("lookup answer from %s: %w", peer, err)
			}
			s.o.Metrics.ReplayQuestions.WithLabelValues(peer, "ok").Inc()
			return ans, nil
		case resp.StatusCode >= 400 && resp.StatusCode < 500 && resp.StatusCode != http.StatusTooManyRequests:
			var e struct {
				Error string `json:"error"`
			}
			_ = json.Unmarshal(raw, &e)
			s.o.Metrics.ReplayQuestions.WithLabelValues(peer, "refused").Inc()
			return nil, fmt.Errorf("%w: %d %s", bmodule.ErrRefused, resp.StatusCode, e.Error)
		}
		failed = true
		return nil, fmt.Errorf("lookup at %s: status %d", peer, resp.StatusCode)
	}
	return ask, &failed
}

// wireBytes reads bytes as a JSON array of numbers, as both hosts write an
// output's BEEF and context, or as a base64 string (go-sdk's encoding).
type wireBytes []byte

func (b *wireBytes) UnmarshalJSON(raw []byte) error {
	if bytes.Equal(raw, []byte("null")) {
		*b = nil
		return nil
	}
	if len(raw) > 0 && raw[0] == '"' {
		var s string
		if err := json.Unmarshal(raw, &s); err != nil {
			return err
		}
		v, err := base64.StdEncoding.DecodeString(s)
		if err != nil {
			return err
		}
		*b = v
		return nil
	}
	var nums []int
	if err := json.Unmarshal(raw, &nums); err != nil {
		return err
	}
	out := make([]byte, len(nums))
	for i, n := range nums {
		if n < 0 || n > 255 {
			return fmt.Errorf("byte %d is %d", i, n)
		}
		out[i] = byte(n)
	}
	*b = out
	return nil
}

// ParseLookupAnswer reads a BRC-24 lookup answer as a host's route writes
// it: an output-list's outputs with their BEEF and index, and their
// contexts in Result as []module.HydratedOutput when any has one; a
// freeform answer's result as raw JSON.
func ParseLookupAnswer(raw []byte) (*lookup.LookupAnswer, error) {
	var w struct {
		Type    string `json:"type"`
		Outputs []struct {
			Beef        wireBytes `json:"beef"`
			OutputIndex uint32    `json:"outputIndex"`
			Context     wireBytes `json:"context"`
		} `json:"outputs"`
		Result json.RawMessage `json:"result"`
	}
	if err := json.Unmarshal(raw, &w); err != nil {
		return nil, err
	}
	switch lookup.AnswerType(w.Type) {
	case lookup.AnswerTypeOutputList:
	case lookup.AnswerTypeFreeform:
		return &lookup.LookupAnswer{Type: lookup.AnswerTypeFreeform, Result: w.Result}, nil
	default:
		return nil, fmt.Errorf("an answer of type %q", w.Type)
	}
	ans := &lookup.LookupAnswer{Type: lookup.AnswerTypeOutputList, Outputs: make([]*lookup.OutputListItem, 0, len(w.Outputs))}
	hydrated := make([]bmodule.HydratedOutput, 0, len(w.Outputs))
	contexts := false
	for _, o := range w.Outputs {
		ans.Outputs = append(ans.Outputs, &lookup.OutputListItem{Beef: o.Beef, OutputIndex: o.OutputIndex})
		hydrated = append(hydrated, bmodule.HydratedOutput{Beef: o.Beef, OutputIndex: o.OutputIndex, Context: o.Context})
		contexts = contexts || o.Context != nil
	}
	if contexts {
		ans.Result = hydrated
	}
	return ans, nil
}

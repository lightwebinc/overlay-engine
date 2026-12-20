package store

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/go-overlay-services/pkg/core/engine"
	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/overlay"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/overlay-engine/internal/metrics"
)

// Store is the engine's storage: an Index and a Blobs composed into the
// plain engine.Storage interface. It deliberately does not implement the
// admission capability (engine.AdmissionStorage).
type Store struct {
	Index Index
	Blobs Blobs

	indexURL, blobsURL string
	m                  *storeMetrics
	log                *slog.Logger
	// The torn blobs (torn.go): startup is on from BeginStartup to
	// EndStartup; pulls holds the mark each GASP pull that started over
	// began with.
	startup   atomic.Bool
	tb        tornState
	pulls     sync.Map
	lastScore atomic.Uint64
	tip       atomic.Uint32
	once      sync.Once
	// lk orders the writers against checkpoints and the deleters
	// (locks.go); ckpt makes checkpoints one at a time and maint the
	// maintenance passes (retention, prune, gc).
	lk    locks
	ckpt  sync.Mutex
	maint sync.Mutex
}

// Compile-time: the plain interface, and nothing more.
var _ engine.Storage = (*Store)(nil)

// Open opens both halves, writes or checks the scope record and returns the
// composed store.
func Open(ctx context.Context, cfg Config) (*Store, error) {
	idx, err := OpenIndex(ctx, cfg.IndexURL, cfg)
	if err != nil {
		return nil, err
	}
	blobs, err := OpenBlobs(cfg.BlobsURL, cfg)
	if err != nil {
		_ = idx.Close()
		return nil, err
	}
	s := &Store{Index: idx, Blobs: blobs, indexURL: cfg.IndexURL, blobsURL: cfg.BlobsURL, m: newStoreMetrics(cfg.Metrics), log: cfg.Log}
	if s.log == nil {
		s.log = slog.Default()
	}
	if cfg.Genesis != "" {
		meta, err := idx.Meta(ctx)
		if err != nil {
			_ = s.Close()
			return nil, err
		}
		switch {
		case meta == nil:
			if err := idx.SetMeta(ctx, Meta{Network: cfg.Network, Genesis: cfg.Genesis, Created: time.Now().UTC().Format(time.RFC3339)}); err != nil {
				_ = s.Close()
				return nil, err
			}
		case meta.Genesis != cfg.Genesis:
			_ = s.Close()
			return nil, fmt.Errorf("%w: index holds genesis %s, this host runs %s (a genesis reset means a fresh store, not a mixed one)", ErrScope, meta.Genesis, cfg.Genesis)
		}
	}
	if cfg.Metrics != nil {
		cfg.Metrics.StoreInfo.WithLabelValues(Backend(cfg.IndexURL), Backend(cfg.BlobsURL)).Set(1)
	}
	tip, err := idx.Tip(ctx)
	if err != nil {
		_ = s.Close()
		return nil, err
	}
	s.tip.Store(tip)
	if err := s.loadReadmits(ctx); err != nil {
		_ = s.Close()
		return nil, err
	}
	return s, nil
}

// SeenHeight tells the store the chain reached height (reconciliation and
// retention do); it is remembered across restarts and never lowered.
func (s *Store) SeenHeight(ctx context.Context, height uint32) {
	s.lk.writes.RLock()
	defer s.lk.writes.RUnlock()
	s.seenHeight(ctx, height)
}

// seenHeight is SeenHeight for a caller that holds writes.
func (s *Store) seenHeight(ctx context.Context, height uint32) {
	for {
		cur := s.tip.Load()
		if height <= cur {
			return
		}
		if s.tip.CompareAndSwap(cur, height) {
			_ = s.Index.SetTip(ctx, height)
			return
		}
	}
}

// Close closes both halves; a second call does nothing.
func (s *Store) Close() (err error) {
	s.once.Do(func() { err = errors.Join(s.Index.Close(), s.Blobs.Close()) })
	return err
}

// Ping is the readiness check: the index answers.
func (s *Store) Ping(ctx context.Context) error {
	_, err := s.Index.Meta(ctx)
	return err
}

// score is the next GASP ordering score: microseconds since the epoch,
// strictly increasing within this process.
func (s *Store) score() uint64 {
	now := uint64(time.Now().UnixMicro()) //nolint:gosec // after 1970
	for {
		last := s.lastScore.Load()
		next := now
		if next <= last {
			next = last + 1
		}
		if s.lastScore.CompareAndSwap(last, next) {
			return next
		}
	}
}

func (s *Store) timed(ctx context.Context, name string, stage metrics.Stage, start time.Time) {
	d := time.Since(start)
	s.m.op(name, d)
	metrics.StagesFrom(ctx).Add(stage, d)
}

// proof returns the block coordinates and merkle root of txid's proof in
// beef, when it carries one.
func proof(beef *transaction.Beef, txid *chainhash.Hash) (root *chainhash.Hash, height uint32, idx uint64) {
	if beef == nil || txid == nil {
		return nil, 0, 0
	}
	tx := beef.FindTransactionByHash(txid)
	if tx == nil || tx.MerklePath == nil {
		return nil, 0, 0
	}
	r, err := tx.MerklePath.ComputeRoot(txid)
	if err != nil {
		return nil, 0, 0
	}
	for _, leaf := range tx.MerklePath.Path[0] {
		if leaf.Hash != nil && leaf.Hash.Equal(*txid) {
			idx = leaf.Offset
			break
		}
	}
	return r, tx.MerklePath.BlockHeight, idx
}

// InsertOutputs writes the BEEF once per txid (before any row), then the
// output rows, the transaction's meta and, when the BEEF carries the
// subject's proof, its block coordinates and root.
func (s *Store) InsertOutputs(ctx context.Context, topic string, txid *chainhash.Hash, outputs []uint32, outpointsConsumed []*transaction.Outpoint, beef *transaction.Beef, ancillaryTxids []*chainhash.Hash) error {
	if txid == nil {
		return errors.New("store: InsertOutputs without a txid")
	}
	if err := validTopic(topic); err != nil {
		return err
	}
	// The blob and the rows under the txid's stripe: a deleter never
	// removes a blob between the two (locks.go).
	stripe := s.lk.stripe(*txid)
	stripe.RLock()
	defer stripe.RUnlock()
	s.lk.writes.RLock()
	defer s.lk.writes.RUnlock()
	txm := &TxMeta{Txid: *txid}
	var root *chainhash.Hash
	var height uint32
	var idx uint64
	if beef != nil {
		t0 := time.Now()
		raw, err := beef.AtomicBytes(txid)
		if err != nil {
			return fmt.Errorf("store: serialize BEEF: %w", err)
		}
		if err := s.Blobs.Put(ctx, *txid, raw); err != nil {
			return fmt.Errorf("store: write blob: %w", err)
		}
		s.timed(ctx, "blob_put", metrics.StagePayload, t0)
		txm.Blob, txm.BlobBytes = true, uint64(len(raw))
		root, height, idx = proof(beef, txid)
	}
	t0 := time.Now()
	consumed := derefOutpoints(outpointsConsumed)
	anc := derefHashes(ancillaryTxids)
	recs := make([]*Record, 0, len(outputs))
	for _, vout := range outputs {
		recs = append(recs, &Record{
			Topic: topic, Outpoint: transaction.Outpoint{Txid: *txid, Index: vout},
			Score: s.score(), BlockHeight: height, BlockIdx: idx, MerkleRoot: root,
			OutputsConsumed: consumed, AncillaryTxids: anc,
		})
	}
	err := s.Index.Insert(ctx, recs, txm)
	s.timed(ctx, "insert", metrics.StageCommit, t0)
	return err
}

func derefOutpoints(in []*transaction.Outpoint) []transaction.Outpoint {
	out := make([]transaction.Outpoint, 0, len(in))
	for _, op := range in {
		if op != nil {
			out = append(out, *op)
		}
	}
	return out
}

func derefHashes(in []*chainhash.Hash) []chainhash.Hash {
	out := make([]chainhash.Hash, 0, len(in))
	for _, h := range in {
		if h != nil {
			out = append(out, *h)
		}
	}
	return out
}

func refOutpoints(in []transaction.Outpoint) []*transaction.Outpoint {
	out := make([]*transaction.Outpoint, len(in))
	for i := range in {
		op := in[i]
		out[i] = &op
	}
	return out
}

func refHashes(in []chainhash.Hash) []*chainhash.Hash {
	out := make([]*chainhash.Hash, len(in))
	for i := range in {
		h := in[i]
		out[i] = &h
	}
	return out
}

// output converts a row to the engine's shape, loading the BEEF when asked.
// A torn blob (torn.go) is never served: with skipTorn (a list read) the
// answer is nil, nil and the row is left out; otherwise (a point read) the
// row comes without BEEF, as for an absent blob.
func (s *Store) output(ctx context.Context, r *Record, includeBEEF, skipTorn bool) (*engine.Output, error) {
	o := &engine.Output{
		Outpoint: r.Outpoint, Topic: r.Topic, Spent: r.Spent,
		OutputsConsumed: refOutpoints(r.OutputsConsumed), ConsumedBy: refOutpoints(r.ConsumedBy),
		BlockHeight: r.BlockHeight, BlockIdx: r.BlockIdx, Score: float64(r.Score),
		AncillaryTxids: refHashes(r.AncillaryTxids), MerkleRoot: r.MerkleRoot,
		MerkleState: engine.MerkleState(r.MerkleState),
	}
	if includeBEEF {
		beef, err := s.beef(ctx, r.Outpoint.Txid)
		switch {
		case errors.Is(err, errTorn) && skipTorn:
			return nil, nil
		case errors.Is(err, errTorn):
		case err != nil:
			return nil, err
		default:
			o.Beef = beef
		}
	}
	return o, nil
}

// beef loads and parses a transaction's blob; nil when it is not held. A
// torn blob (torn.go) is recorded and answered as errTorn, never as BEEF.
func (s *Store) beef(ctx context.Context, txid chainhash.Hash) (*transaction.Beef, error) {
	t0 := time.Now()
	raw, err := s.Blobs.Get(ctx, txid)
	s.m.op("blob_get", time.Since(t0))
	if err != nil {
		return nil, fmt.Errorf("store: read blob %s: %w", txid.String(), err)
	}
	if raw == nil {
		return nil, nil
	}
	beef, err := parseBlob(raw, txid)
	if err != nil {
		reason, repairable := s.tornReason(ctx, txid, raw)
		s.tornRead(txid, reason, repairable, err)
		return nil, err
	}
	return beef, nil
}

// Transaction returns a held transaction with the ancestry and proofs its
// blob carries, or nil, nil when no blob is held (never admitted, or
// unlinked by retention). One blob serves every topic. GASP catch-up reads it
// so that an ancestor this host already holds is never fetched from a peer.
func (s *Store) Transaction(ctx context.Context, txid chainhash.Hash) (*transaction.Transaction, error) {
	beef, err := s.beef(ctx, txid)
	if errors.Is(err, errTorn) {
		return nil, nil
	}
	if err != nil || beef == nil {
		return nil, err
	}
	return beef.FindAtomicTransactionByHash(&txid), nil
}

// FindOutput returns one output, or nil, nil when absent.
func (s *Store) FindOutput(ctx context.Context, outpoint *transaction.Outpoint, topic *string, spent *bool, includeBEEF bool) (*engine.Output, error) {
	if outpoint == nil {
		return nil, nil
	}
	t0 := time.Now()
	recs, err := s.Index.Get(ctx, *outpoint, topic)
	s.m.op("get", time.Since(t0))
	if err != nil {
		return nil, err
	}
	for _, r := range recs {
		if spent != nil && r.Spent != *spent {
			continue
		}
		return s.output(ctx, r, includeBEEF, skipTornFrom(ctx))
	}
	return nil, nil
}

// FindOutputs is slot-aligned with outpoints: a nil for each one absent.
func (s *Store) FindOutputs(ctx context.Context, outpoints []*transaction.Outpoint, topic string, spent *bool, includeBEEF bool) ([]*engine.Output, error) {
	out := make([]*engine.Output, len(outpoints))
	for i, op := range outpoints {
		o, err := s.FindOutput(ctx, op, &topic, spent, includeBEEF)
		if err != nil {
			return nil, err
		}
		out[i] = o
	}
	return out, nil
}

// FindOutputsForTransaction finds the outputs a transaction created, across topics.
func (s *Store) FindOutputsForTransaction(ctx context.Context, txid *chainhash.Hash, includeBEEF bool) ([]*engine.Output, error) {
	if txid == nil {
		return nil, nil
	}
	t0 := time.Now()
	recs, err := s.Index.ByTxid(ctx, *txid)
	s.m.op("by_txid", time.Since(t0))
	if err != nil {
		return nil, err
	}
	return s.outputs(ctx, recs, includeBEEF)
}

func (s *Store) outputs(ctx context.Context, recs []*Record, includeBEEF bool) ([]*engine.Output, error) {
	out := make([]*engine.Output, 0, len(recs))
	if includeBEEF {
		s.metAtStart(recs)
	}
	// A torn blob's rows are left out, every one of them.
	var torn map[chainhash.Hash]bool
	for _, r := range recs {
		if torn[r.Outpoint.Txid] {
			continue
		}
		o, err := s.output(ctx, r, includeBEEF, true)
		if err != nil {
			return nil, err
		}
		if o == nil {
			if torn == nil {
				torn = map[chainhash.Hash]bool{}
			}
			torn[r.Outpoint.Txid] = true
			continue
		}
		out = append(out, o)
	}
	return out, nil
}

// FindUTXOsForTopic lists unspent outputs with score >= since in score
// order (the TypeScript reference's comparison), at most limit.
func (s *Store) FindUTXOsForTopic(ctx context.Context, topic string, since float64, limit uint32, includeBEEF bool) ([]*engine.Output, error) {
	var from uint64
	if since > 0 {
		from = uint64(since)
	}
	unspent := false
	t0 := time.Now()
	recs, err := s.Index.Scan(ctx, topic, from, limit, &unspent)
	s.m.op("scan", time.Since(t0))
	if err != nil {
		return nil, err
	}
	out, err := s.outputs(ctx, recs, includeBEEF)
	if err != nil {
		return nil, err
	}
	// A page short of a torn blob's rows is filled from past it: a short
	// page is the end of the topic to a caller that pages (a module's
	// restore).
	asked := int(limit)
	for limit > 0 && len(recs) == asked && len(out) < int(limit) {
		asked = int(limit) - len(out)
		recs, err = s.Index.Scan(ctx, topic, recs[len(recs)-1].Score+1, uint32(asked), &unspent) //nolint:gosec // below limit
		if err != nil {
			return nil, err
		}
		more, err := s.outputs(ctx, recs, includeBEEF)
		if err != nil {
			return nil, err
		}
		out = append(out, more...)
	}
	return out, nil
}

// DeleteOutput deletes an output from a topic.
func (s *Store) DeleteOutput(ctx context.Context, outpoint *transaction.Outpoint, topic string) error {
	if outpoint == nil {
		return nil
	}
	t0 := time.Now()
	defer s.timed(ctx, "delete", metrics.StageCommit, t0)
	return s.lk.writing(func() error { return s.Index.Delete(ctx, topic, *outpoint, s.tip.Load()) })
}

// MarkUTXOsAsSpent marks the outputs as spent by spendTxid.
func (s *Store) MarkUTXOsAsSpent(ctx context.Context, outpoints []*transaction.Outpoint, topic string, spendTxid *chainhash.Hash) error {
	if spendTxid == nil {
		return errors.New("store: MarkUTXOsAsSpent without a spending txid")
	}
	t0 := time.Now()
	defer s.timed(ctx, "spend", metrics.StageCommit, t0)
	return s.lk.writing(func() error { return s.Index.MarkSpent(ctx, topic, derefOutpoints(outpoints), *spendTxid) })
}

// UpdateConsumedBy sets the outpoints that consume an output.
func (s *Store) UpdateConsumedBy(ctx context.Context, outpoint *transaction.Outpoint, topic string, consumedBy []*transaction.Outpoint) error {
	if outpoint == nil {
		return nil
	}
	t0 := time.Now()
	defer s.timed(ctx, "consumed_by", metrics.StageCommit, t0)
	return s.lk.writing(func() error { return s.Index.SetConsumedBy(ctx, topic, *outpoint, derefOutpoints(consumedBy)) })
}

// UpdateTransactionBEEF replaces the blob (a proof arrived) and records the
// root and block coordinates the new proof computes to on every row of the
// transaction, so ReconcileMerkleRoot has something to compare.
func (s *Store) UpdateTransactionBEEF(ctx context.Context, txid *chainhash.Hash, beef *transaction.Beef) error {
	if txid == nil || beef == nil {
		return errors.New("store: UpdateTransactionBEEF without a txid or BEEF")
	}
	stripe := s.lk.stripe(*txid)
	stripe.RLock()
	defer stripe.RUnlock()
	s.lk.writes.RLock()
	defer s.lk.writes.RUnlock()
	t0 := time.Now()
	raw, err := beef.AtomicBytes(txid)
	if err != nil {
		return fmt.Errorf("store: serialize BEEF: %w", err)
	}
	if err := s.Blobs.Put(ctx, *txid, raw); err != nil {
		return fmt.Errorf("store: write blob: %w", err)
	}
	s.timed(ctx, "blob_put", metrics.StagePayload, t0)
	t0 = time.Now()
	defer s.timed(ctx, "update_beef", metrics.StageCommit, t0)
	if err := s.Index.SetTxBlob(ctx, *txid, true, uint64(len(raw))); err != nil {
		return err
	}
	root, height, idx := proof(beef, txid)
	if root == nil {
		return nil
	}
	return s.Index.SetMerkleRoot(ctx, *txid, root, height, idx)
}

// UpdateOutputBlockHeight sets the block height and index of an output.
func (s *Store) UpdateOutputBlockHeight(ctx context.Context, outpoint *transaction.Outpoint, topic string, blockHeight uint32, blockIndex uint64) error {
	if outpoint == nil {
		return nil
	}
	t0 := time.Now()
	defer s.timed(ctx, "block_height", metrics.StageCommit, t0)
	return s.lk.writing(func() error { return s.Index.SetBlock(ctx, topic, *outpoint, blockHeight, blockIndex) })
}

// InsertAppliedTransaction records that a transaction was applied to a topic.
func (s *Store) InsertAppliedTransaction(ctx context.Context, tx *overlay.AppliedTransaction) error {
	if tx == nil || tx.Txid == nil {
		return errors.New("store: InsertAppliedTransaction without a txid")
	}
	t0 := time.Now()
	defer s.timed(ctx, "applied", metrics.StageCommit, t0)
	return s.lk.writing(func() error {
		if err := s.Index.PutApplied(ctx, *tx.Txid, tx.Topic); err != nil {
			return err
		}
		return s.readmitted(ctx, *tx.Txid, tx.Topic)
	})
}

// DoesAppliedTransactionExist reports whether a transaction was applied to a topic.
func (s *Store) DoesAppliedTransactionExist(ctx context.Context, tx *overlay.AppliedTransaction) (bool, error) {
	if tx == nil || tx.Txid == nil {
		return false, nil
	}
	// The host's own answer under the topic's lock, left for the engine's
	// question that follows under the same lock (memo.go).
	if applied, ok := memoFrom(ctx).take(*tx.Txid, tx.Topic); ok {
		return applied, nil
	}
	// An object a torn blob's repair lets in again (torn.go).
	if _, ok := s.Readmit(*tx.Txid, tx.Topic); ok {
		return false, nil
	}
	t0 := time.Now()
	ok, err := s.Index.HasApplied(ctx, *tx.Txid, tx.Topic)
	s.m.op("applied_exists", time.Since(t0))
	return ok, err
}

// DeleteAppliedTransaction forgets that topic applied txid, so the same
// transaction offered again is shown to the topic's manager afresh: what a
// lookup service that drops an object it indexed (bstore's retention and
// retractions) asks for beside DeleteOutput. Not part of engine.Storage;
// the module seam asserts for it.
func (s *Store) DeleteAppliedTransaction(ctx context.Context, txid *chainhash.Hash, topic string) error {
	if txid == nil {
		return errors.New("store: DeleteAppliedTransaction without a txid")
	}
	t0 := time.Now()
	defer s.timed(ctx, "applied_delete", metrics.StageCommit, t0)
	return s.lk.writing(func() error { return s.Index.DeleteApplied(ctx, *txid, topic) })
}

// DropTopic forgets a topic: every row of it, spent or not, and every
// applied record, so that the same objects offered again are decided
// afresh by whatever manages the topic now. Blobs and transaction meta stay
// (another topic may hold the transaction; retention reclaims the rest).
// The operator's tool for handing a topic from one module to another
// (store drop-topic); never called by the engine.
func (s *Store) DropTopic(ctx context.Context, topic string) (rows, applied int, err error) {
	recs, err := s.Index.Scan(ctx, topic, 0, 0, nil)
	if err != nil {
		return 0, 0, err
	}
	tip := s.tip.Load()
	for _, r := range recs {
		if err := s.lk.writing(func() error { return s.Index.Delete(ctx, topic, r.Outpoint, tip) }); err != nil {
			return rows, 0, err
		}
		rows++
	}
	// A torn blob's mark and readmissions (torn.go) go with the topic.
	if err := s.lk.writing(func() error {
		if err := s.dropReadmits(ctx, topic); err != nil {
			return err
		}
		return s.Index.SetInteraction(ctx, tornMark, topic, 0)
	}); err != nil {
		return rows, 0, err
	}
	txids, err := s.Index.Applied(ctx, topic)
	if err != nil {
		return rows, 0, err
	}
	for _, txid := range txids {
		if err := s.lk.writing(func() error { return s.Index.DeleteApplied(ctx, txid, topic) }); err != nil {
			return rows, applied, err
		}
		applied++
	}
	return rows, applied, nil
}

// UpdateLastInteraction records when a host was last asked about a topic.
func (s *Store) UpdateLastInteraction(ctx context.Context, host, topic string, since float64) error {
	return s.lk.writing(func() error { return s.setCursor(ctx, host, topic, since) })
}

// GetLastInteraction returns when a host was last asked about a topic: the
// start once after a torn blob's repair left the topic an object to admit
// again (torn.go).
func (s *Store) GetLastInteraction(ctx context.Context, host, topic string) (float64, error) {
	return s.cursor(ctx, host, topic)
}

// FindOutpointsByMerkleState lists up to limit outpoints of a topic in a Merkle state.
func (s *Store) FindOutpointsByMerkleState(ctx context.Context, topic string, state engine.MerkleState, limit uint32) ([]*transaction.Outpoint, error) {
	ops, err := s.Index.ByMerkleState(ctx, topic, uint8(state), limit)
	if err != nil {
		return nil, err
	}
	return refOutpoints(ops), nil
}

// ReconcileMerkleRoot applies upstream's rule to every row of the topic at
// the height: no stored root stays Unmined, a matching root becomes
// Validated, a differing one Invalidated. (Immutable is never set here: the
// engine's "old enough" promotion is a lookup-side policy this host does not
// run.)
func (s *Store) ReconcileMerkleRoot(ctx context.Context, topic string, blockHeight uint32, merkleRoot *chainhash.Hash) error {
	if merkleRoot == nil {
		return errors.New("store: ReconcileMerkleRoot without a root")
	}
	t0 := time.Now()
	defer func() { s.m.op("reconcile", time.Since(t0)) }()
	s.lk.writes.RLock()
	defer s.lk.writes.RUnlock()
	s.seenHeight(ctx, blockHeight)
	recs, err := s.Index.AtHeight(ctx, topic, blockHeight)
	if err != nil {
		return err
	}
	var updates []StateUpdate
	for _, r := range recs {
		var next uint8
		switch {
		case r.MerkleRoot == nil:
			next = uint8(engine.MerkleStateUnmined)
		case r.MerkleRoot.Equal(*merkleRoot):
			next = uint8(engine.MerkleStateValidated)
			if r.MerkleState == uint8(engine.MerkleStateImmutable) {
				next = r.MerkleState
			}
		default:
			next = uint8(engine.MerkleStateInvalidated)
		}
		if next != r.MerkleState {
			updates = append(updates, StateUpdate{Topic: topic, Outpoint: r.Outpoint, State: next})
		}
	}
	if len(updates) == 0 {
		return nil
	}
	return s.Index.SetMerkleStates(ctx, updates)
}

// LoadAncillaryBeef merges the blobs of the output's ancillary transactions
// into its Beef. A blob retention removed is skipped, as upstream skips an
// absent one.
func (s *Store) LoadAncillaryBeef(ctx context.Context, output *engine.Output) error {
	if output == nil || output.Beef == nil {
		return nil
	}
	for _, txid := range output.AncillaryTxids {
		if txid == nil {
			continue
		}
		beef, err := s.beef(ctx, *txid)
		if err != nil || beef == nil {
			continue
		}
		if err := output.Beef.MergeBeef(beef); err != nil {
			return err
		}
	}
	return nil
}

// provenState is validated or immutable.
func provenState(state uint8) bool {
	return state == uint8(engine.MerkleStateValidated) || state == uint8(engine.MerkleStateImmutable)
}

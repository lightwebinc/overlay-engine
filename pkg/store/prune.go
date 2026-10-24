package store

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
)

// The anytx retention: what a topic anytx carries admitted longer ago than
// the topic keeps it goes, as the TypeScript host's lab prune does
// (overlay-lab-prune): the output rows, spent or not; the topic's applied
// record of each transaction none of whose rows is left in the topic; and,
// once no row and no applied record of a transaction is left in any topic,
// its meta and its blob. An applied record whose rows the engine removed
// before (spent, not retained) goes once it is older than the cut too; one
// written before applied records kept a time counts as older than any.
//
// It runs online, in batches of rows: each transaction under its stripe
// (locks.go) in one index batch, the index synced, then the blobs, each
// checked again under its stripe so a blob an admission rewrote meanwhile
// stays. Between batches it rests as long as the batch took, so it never
// holds the admission path for more than one transaction's index batch.
// Applications' modules keep their own retention; the host hands this pass
// only topics anytx manages.

// PruneOptions configure one pass.
type PruneOptions struct {
	// Topics are the topics pruned.
	Topics []string
	// Keep is how long a row is kept after it was admitted (its score).
	Keep time.Duration
	// Batch is rows (or applied records) per batch; 0 is 512.
	Batch int
	// DryRun counts and removes nothing.
	DryRun bool
	// Now is the clock; nil is time.Now.
	Now func() time.Time
}

// PruneTopic is one topic's part of a pass.
type PruneTopic struct {
	// Outputs are rows removed (or, dry, older than the cut).
	Outputs int `json:"outputs"`
	// Applied are applied records removed (dry: older than the cut with no
	// row left in the topic, the expired rows' transactions not counted).
	Applied int `json:"applied"`
	// Transactions are the distinct transactions of the rows (dry only).
	Transactions int `json:"transactions,omitempty"`
	// OldestSeconds is the age of the oldest row left; -1 when none.
	OldestSeconds float64 `json:"oldest_seconds"`
}

// PruneResult is what one pass did.
type PruneResult struct {
	DryRun bool      `json:"dry_run"`
	Cut    time.Time `json:"cut"`
	// Topics is by topic.
	Topics map[string]*PruneTopic `json:"topics"`
	// Transactions forgotten: meta (and blob) removed.
	Transactions int     `json:"transactions"`
	Blobs        int     `json:"blobs"`
	BlobBytes    uint64  `json:"blob_bytes"`
	TookMS       float64 `json:"took_ms"`
}

// Prune runs one pass, after any maintenance pass (retention, prune, gc)
// running.
func (s *Store) Prune(ctx context.Context, o PruneOptions) (PruneResult, error) {
	s.maint.Lock()
	defer s.maint.Unlock()
	return s.pruneRun(ctx, o)
}

// TryPrune is Prune unless a maintenance pass is running, when it answers
// ok false at once.
func (s *Store) TryPrune(ctx context.Context, o PruneOptions) (res PruneResult, ok bool, err error) {
	if !s.maint.TryLock() {
		return res, false, nil
	}
	defer s.maint.Unlock()
	res, err = s.pruneRun(ctx, o)
	return res, true, err
}

func (s *Store) pruneRun(ctx context.Context, o PruneOptions) (PruneResult, error) {
	start := time.Now()
	res, err := s.prune(ctx, o)
	res.TookMS = ms(time.Since(start))
	if !o.DryRun {
		result := "ok"
		if err != nil {
			result = "error"
		}
		s.m.prune(result, &res, time.Since(start))
	}
	return res, err
}

type forgetItem struct {
	txid  chainhash.Hash
	vouts []uint32
}

func (s *Store) prune(ctx context.Context, o PruneOptions) (PruneResult, error) {
	now := time.Now
	if o.Now != nil {
		now = o.Now
	}
	batch := o.Batch
	if batch <= 0 {
		batch = 512
	}
	t := now()
	res := PruneResult{DryRun: o.DryRun, Cut: t.Add(-o.Keep).UTC(), Topics: map[string]*PruneTopic{}}
	if o.Keep <= 0 {
		return res, errors.New("store: prune without a keep")
	}
	cut := uint64(res.Cut.UnixMicro()) //nolint:gosec // after 1970
	for _, topic := range o.Topics {
		pt := &PruneTopic{OldestSeconds: -1}
		res.Topics[topic] = pt
		if o.DryRun {
			if err := s.pruneDry(ctx, topic, cut, batch, pt); err != nil {
				return res, err
			}
		} else if err := s.pruneTopic(ctx, topic, cut, batch, &res, pt); err != nil {
			return res, err
		}
		oldest, err := s.Index.Expired(ctx, topic, math.MaxUint64, 1)
		if err != nil {
			return res, err
		}
		if len(oldest) > 0 {
			pt.OldestSeconds = max(0, float64(t.UnixMicro()-int64(oldest[0].Score))/1e6) //nolint:gosec // microseconds fit
		}
	}
	return res, nil
}

func (s *Store) pruneTopic(ctx context.Context, topic string, cut uint64, batch int, res *PruneResult, pt *PruneTopic) error {
	// The rows older than the cut, oldest first, with what then refers to
	// nothing.
	var stuck *Record
	for {
		recs, err := s.Index.Expired(ctx, topic, cut, batch)
		if err != nil {
			return err
		}
		if len(recs) == 0 {
			break
		}
		if stuck != nil && recs[0].Outpoint == stuck.Outpoint {
			return errors.New("store: prune made no progress on rows it listed")
		}
		var items []forgetItem
		at := map[chainhash.Hash]int{}
		for _, r := range recs {
			i, ok := at[r.Outpoint.Txid]
			if !ok {
				i = len(items)
				at[r.Outpoint.Txid] = i
				items = append(items, forgetItem{txid: r.Outpoint.Txid})
			}
			items[i].vouts = append(items[i].vouts, r.Outpoint.Index)
		}
		t0 := time.Now()
		n, err := s.forget(ctx, topic, items, math.MaxUint64, res, pt)
		if err != nil {
			return err
		}
		stuck = nil
		if n == 0 {
			stuck = recs[0] // removed meanwhile, or a fault: the next listing says
		}
		if err := rest(ctx, time.Since(t0)); err != nil {
			return err
		}
	}
	// Applied records older than the cut whose rows are gone already (the
	// engine removed them as spent), or that never had any.
	var after *chainhash.Hash
	for {
		recs, err := s.Index.AppliedPage(ctx, topic, after, batch)
		if err != nil {
			return err
		}
		if len(recs) == 0 {
			return nil
		}
		after = &recs[len(recs)-1].Txid
		var items []forgetItem
		for _, r := range recs {
			if r.At < cut {
				items = append(items, forgetItem{txid: r.Txid})
			}
		}
		t0 := time.Now()
		if _, err := s.forget(ctx, topic, items, cut, res, pt); err != nil {
			return err
		}
		if len(recs) < batch {
			return nil
		}
		if err := rest(ctx, time.Since(t0)); err != nil {
			return err
		}
	}
}

// forget removes one batch: each transaction's rows in one index batch
// under its stripe, then (the index synced first, so a power loss never
// leaves a row without its blob) each blob nothing refers to, checked
// again under the stripe. It answers the rows and records it removed.
func (s *Store) forget(ctx context.Context, topic string, items []forgetItem, appliedBefore uint64, res *PruneResult, pt *PruneTopic) (int, error) {
	if len(items) == 0 {
		return 0, nil
	}
	s.lk.fence.RLock()
	defer s.lk.fence.RUnlock()
	tip := s.tip.Load()
	type blob struct {
		txid  chainhash.Hash
		bytes uint64
	}
	var blobs []blob
	n := 0
	for _, it := range items {
		stripe := s.lk.stripe(it.txid)
		stripe.Lock()
		var f Forgotten
		err := s.lk.writing(func() (err error) {
			f, err = s.Index.Forget(ctx, topic, it.txid, it.vouts, appliedBefore, tip)
			return err
		})
		stripe.Unlock()
		if err != nil {
			return n, err
		}
		pt.Outputs += f.Rows
		n += f.Rows
		if f.Applied {
			pt.Applied++
			n++
		}
		if f.Meta {
			res.Transactions++
			if f.Blob {
				blobs = append(blobs, blob{it.txid, f.BlobBytes})
			}
		}
	}
	if len(blobs) == 0 {
		return n, nil
	}
	if err := s.Index.Sync(); err != nil {
		return n, err
	}
	for _, b := range blobs {
		removed, err := s.removeBlob(ctx, b.txid)
		if err != nil {
			return n, err
		}
		if removed {
			res.Blobs++
			res.BlobBytes += b.bytes
		}
	}
	return n, nil
}

// removeBlob deletes a blob whose meta is gone (or says no blob is held),
// under the txid's stripe: an admission that wrote it again since holds a
// meta that claims it, and it stays. The caller holds fence.
func (s *Store) removeBlob(ctx context.Context, txid chainhash.Hash) (bool, error) {
	stripe := s.lk.stripe(txid)
	stripe.Lock()
	defer stripe.Unlock()
	m, err := s.Index.Tx(ctx, txid)
	if err != nil || (m != nil && m.Blob) {
		return false, err
	}
	return true, s.Blobs.Delete(ctx, txid)
}

func (s *Store) pruneDry(ctx context.Context, topic string, cut uint64, batch int, pt *PruneTopic) error {
	recs, err := s.Index.Expired(ctx, topic, cut, 0)
	if err != nil {
		return err
	}
	seen := map[chainhash.Hash]bool{}
	for _, r := range recs {
		pt.Outputs++
		if !seen[r.Outpoint.Txid] {
			seen[r.Outpoint.Txid] = true
			pt.Transactions++
		}
	}
	var after *chainhash.Hash
	for {
		page, err := s.Index.AppliedPage(ctx, topic, after, batch)
		if err != nil || len(page) == 0 {
			return err
		}
		after = &page[len(page)-1].Txid
		for _, r := range page {
			if r.At >= cut || seen[r.Txid] {
				continue
			}
			rows, err := s.Index.ByTxid(ctx, r.Txid)
			if err != nil {
				return err
			}
			held := false
			for _, row := range rows {
				held = held || row.Topic == topic
			}
			if !held {
				pt.Applied++
			}
		}
		if len(page) < batch {
			return nil
		}
	}
}

// rest waits as long as the batch took (at most a second), so a pass
// leaves the disk and the index to admissions at least half the time.
func rest(ctx context.Context, took time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(min(took, time.Second)):
		return nil
	}
}

// RunPrune runs a pass every interval until ctx ends, the first one
// interval after it starts. No topics or no keep: it returns at once.
func (s *Store) RunPrune(ctx context.Context, o PruneOptions, every time.Duration, log *slog.Logger) {
	if len(o.Topics) == 0 || o.Keep <= 0 || every <= 0 {
		return
	}
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		res, err := s.Prune(ctx, o)
		if err != nil {
			if !errors.Is(err, context.Canceled) {
				log.Warn("anytx retention failed", "err", err, "transactions", res.Transactions)
			}
			continue
		}
		outputs, applied := 0, 0
		for _, pt := range res.Topics {
			outputs += pt.Outputs
			applied += pt.Applied
		}
		if outputs+applied+res.Transactions > 0 {
			log.Info("anytx retention", "cut", res.Cut.Format(time.RFC3339), "outputs", outputs, "applied", applied,
				"transactions", res.Transactions, "blobs", res.Blobs, "bytes", res.BlobBytes, "took_ms", res.TookMS)
		}
	}
}

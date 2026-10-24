package store

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
)

// RetentionResult is what one retention pass did.
type RetentionResult struct {
	// MaxHeight is the newest height whose spent-and-proven transactions
	// were eligible (tip - blocks).
	MaxHeight uint32
	// Candidates is how many transactions were all-spent with a blob held
	// before the pass.
	Candidates int
	Unlinked   int
	Bytes      uint64
}

// Retention unlinks the BEEF blobs of transactions whose outputs are all
// spent and all proven at heights at least blocks below tip. Index rows
// stay: the outpoint, its spend and its proof state remain answerable; only
// the bytes go. A transaction consumed later by LoadAncillaryBeef or a
// lookup with BEEF then answers without them, as upstream does for an absent
// blob.
func (s *Store) Retention(ctx context.Context, tip, blocks uint32) (RetentionResult, error) {
	start := time.Now()
	var res RetentionResult
	if tip <= blocks {
		return res, nil
	}
	s.maint.Lock()
	defer s.maint.Unlock()
	res.MaxHeight = tip - blocks
	s.SeenHeight(ctx, tip)
	st, err := s.Index.Stats(ctx)
	if err == nil {
		res.Candidates = int(st.Candidates) //nolint:gosec // a count
	}
	err = s.retain(ctx, &res)
	result := "ok"
	if err != nil {
		result = "error"
	}
	s.m.retention(result, res.Unlinked, res.Bytes, res.Candidates-res.Unlinked, time.Since(start))
	return res, err
}

func (s *Store) retain(ctx context.Context, res *RetentionResult) error {
	for {
		txids, err := s.Index.RetentionCandidates(ctx, res.MaxHeight, 1000)
		if err != nil {
			return err
		}
		if len(txids) == 0 {
			return nil
		}
		unlinked, err := s.unlinkRetained(ctx, txids, res.MaxHeight)
		if err != nil {
			return err
		}
		for _, n := range unlinked {
			res.Unlinked++
			res.Bytes += n
		}
		if len(unlinked) == 0 || len(txids) < 1000 {
			return nil
		}
	}
}

// unlinkRetained unlinks one batch of candidates, each decided again under
// its stripe (an admission may have given it a fresh unspent row since the
// listing) and no blob going while a checkpoint runs (locks.go). It answers
// the bytes of each it unlinked.
func (s *Store) unlinkRetained(ctx context.Context, txids []chainhash.Hash, maxHeight uint32) ([]uint64, error) {
	s.lk.fence.RLock()
	defer s.lk.fence.RUnlock()
	var out []uint64
	for _, txid := range txids {
		stripe := s.lk.stripe(txid)
		stripe.Lock()
		n, ok, err := func() (uint64, bool, error) {
			meta, err := s.Index.Tx(ctx, txid)
			if err != nil || meta == nil {
				return 0, false, err
			}
			recs, err := s.Index.ByTxid(ctx, txid)
			if err != nil || !eligible(meta, recs, maxHeight) {
				return 0, false, err
			}
			if err := s.Blobs.Delete(ctx, txid); err != nil {
				return 0, false, err
			}
			// Marking the row AFTER the unlink: a crash between the two
			// leaves a candidate whose blob is already gone, which the
			// next pass unlinks again (a no-op) and marks.
			return meta.BlobBytes, true, s.lk.writing(func() error { return s.Index.SetTxBlob(ctx, txid, false, 0) })
		}()
		stripe.Unlock()
		if err != nil {
			return out, err
		}
		if ok {
			out = append(out, n)
		}
	}
	return out, nil
}

// Tip is where the retention job asks for the chain height.
type Tip interface {
	FreshHeight(ctx context.Context) (uint32, error)
}

// RunRetention runs Retention every interval until ctx ends. blocks 0
// disables it.
func (s *Store) RunRetention(ctx context.Context, tip Tip, blocks uint32, every time.Duration, log *slog.Logger) {
	if blocks == 0 || every <= 0 {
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
		h, err := tip.FreshHeight(ctx)
		if err != nil {
			if !errors.Is(err, context.Canceled) {
				log.Warn("retention: no tip", "err", err)
			}
			continue
		}
		res, err := s.Retention(ctx, h, blocks)
		if err != nil {
			log.Warn("retention failed", "err", err, "unlinked", res.Unlinked)
			continue
		}
		if res.Unlinked > 0 {
			log.Info("retention", "tip", h, "max_height", res.MaxHeight, "unlinked", res.Unlinked, "bytes", res.Bytes)
		}
	}
}

// lastRowRemoved records on the transaction's meta what the last row said
// when the engine removed it.
func lastRowRemoved(m *TxMeta, row *Record, tip uint32) {
	m.AllSpent = true
	if provenState(row.MerkleState) && row.BlockHeight > m.ProvenHeight {
		m.ProvenHeight = row.BlockHeight
	}
	if m.DeletedHeight == 0 && tip > 0 {
		m.DeletedHeight = tip
	}
}

// eligible is the retention rule. With rows: every row spent and proven at
// a height no greater than maxHeight. Without rows (the engine removed them
// as spent, not retained): proven at such a height when removed, or removed
// when the chain was at such a height.
func eligible(m *TxMeta, recs []*Record, maxHeight uint32) bool {
	if !m.Blob || !m.AllSpent {
		return false
	}
	if len(recs) == 0 {
		return (m.ProvenHeight > 0 && m.ProvenHeight <= maxHeight) || (m.DeletedHeight > 0 && m.DeletedHeight <= maxHeight)
	}
	for _, r := range recs {
		if !r.Spent || r.BlockHeight == 0 || r.BlockHeight > maxHeight || !provenState(r.MerkleState) {
			return false
		}
	}
	return true
}

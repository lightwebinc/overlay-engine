package store

import (
	"context"
	"fmt"

	"github.com/bsv-blockchain/go-sdk/chainhash"
)

// CheckReport is what Check found.
type CheckReport struct {
	Transactions uint64
	Outputs      uint64
	Blobs        uint64
	// MissingBlobs are transactions the index says hold a blob whose file is
	// absent: an output without its bytes. The one inconsistency the write
	// order is designed to prevent.
	MissingBlobs []chainhash.Hash
	// OrphanRows are output rows whose transaction row is absent.
	OrphanRows []string
	// Unreferenced are blobs no transaction row claims: a blob written for
	// an admission whose index batch never committed (a crash between the
	// two). Harmless; the next retention or a re-delivery resolves it.
	Unreferenced []chainhash.Hash
}

// OK is true when nothing is missing (unreferenced blobs do not count).
func (r CheckReport) OK() bool { return len(r.MissingBlobs) == 0 && len(r.OrphanRows) == 0 }

func (r CheckReport) String() string {
	return fmt.Sprintf("transactions %d, outputs %d, blobs %d; missing blobs %d, orphan rows %d, unreferenced blobs %d",
		r.Transactions, r.Outputs, r.Blobs, len(r.MissingBlobs), len(r.OrphanRows), len(r.Unreferenced))
}

// Check walks the index and the blobs and reports what disagrees.
func (s *Store) Check(ctx context.Context) (CheckReport, error) {
	var rep CheckReport
	held := map[chainhash.Hash]bool{}
	if err := s.Index.Txs(ctx, func(m TxMeta) error {
		rep.Transactions++
		held[m.Txid] = m.Blob
		if !m.Blob {
			return nil
		}
		ok, err := s.Blobs.Has(ctx, m.Txid)
		if err != nil {
			return err
		}
		if !ok {
			rep.MissingBlobs = append(rep.MissingBlobs, m.Txid)
		}
		return nil
	}); err != nil {
		return rep, err
	}
	topics, err := s.Index.Topics(ctx)
	if err != nil {
		return rep, err
	}
	for _, t := range topics {
		recs, err := s.Index.Scan(ctx, t, 0, 0, nil)
		if err != nil {
			return rep, err
		}
		for _, r := range recs {
			rep.Outputs++
			if _, ok := held[r.Outpoint.Txid]; !ok {
				rep.OrphanRows = append(rep.OrphanRows, r.Outpoint.String()+" in "+t)
			}
		}
	}
	if err := s.Blobs.Walk(ctx, func(txid chainhash.Hash, _ int64) error {
		rep.Blobs++
		if !held[txid] {
			rep.Unreferenced = append(rep.Unreferenced, txid)
		}
		return nil
	}); err != nil {
		return rep, err
	}
	return rep, nil
}

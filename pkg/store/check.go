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
	// absent: an output without its bytes. An inconsistency the write
	// order is designed to prevent.
	MissingBlobs []chainhash.Hash
	// TornBlobs are transactions whose blob file is there but is not their
	// BEEF (torn.go). Never served; the clearly torn ones (empty, zeros,
	// short: a power loss with the blob fsync off) are repaired at a start
	// or by RepairBlobs, the others never.
	TornBlobs []Torn
	// OrphanRows are output rows whose transaction row is absent.
	OrphanRows []string
	// Unreferenced are blobs no transaction row claims: a blob written for
	// an admission whose index batch never committed (a crash between the
	// two). Harmless; a re-delivery or store gc resolves it.
	Unreferenced []chainhash.Hash
}

// Torn is one torn blob: why (a torn reason), the parse error, and
// whether a repair takes it.
type Torn struct {
	Txid       chainhash.Hash
	Reason     string
	Why        string
	Repairable bool
}

// OK is true when nothing is missing or torn (unreferenced blobs do not
// count).
func (r CheckReport) OK() bool {
	return len(r.MissingBlobs) == 0 && len(r.TornBlobs) == 0 && len(r.OrphanRows) == 0
}

func (r CheckReport) String() string {
	return fmt.Sprintf("transactions %d, outputs %d, blobs %d; missing blobs %d, torn blobs %d, orphan rows %d, unreferenced blobs %d",
		r.Transactions, r.Outputs, r.Blobs, len(r.MissingBlobs), len(r.TornBlobs), len(r.OrphanRows), len(r.Unreferenced))
}

// Repairable are the transactions RepairBlobs takes: clearly torn, then
// missing.
func (r CheckReport) Repairable() []chainhash.Hash {
	out := make([]chainhash.Hash, 0, len(r.TornBlobs)+len(r.MissingBlobs))
	for _, t := range r.TornBlobs {
		if t.Repairable {
			out = append(out, t.Txid)
		}
	}
	return append(out, r.MissingBlobs...)
}

// Check walks the index and the blobs and reports what disagrees. Every
// blob the index claims is read and parsed (a torn one is reported, not
// repaired), so a check reads the whole blob store.
func (s *Store) Check(ctx context.Context) (CheckReport, error) {
	var rep CheckReport
	held := map[chainhash.Hash]bool{}
	if err := s.Index.Txs(ctx, func(m TxMeta) error {
		rep.Transactions++
		held[m.Txid] = m.Blob
		if !m.Blob {
			return nil
		}
		raw, err := s.Blobs.Get(ctx, m.Txid)
		if err != nil {
			return err
		}
		if raw == nil {
			rep.MissingBlobs = append(rep.MissingBlobs, m.Txid)
			return nil
		}
		if _, err := parseBlob(raw, m.Txid); err != nil {
			reason, ok := s.tornReason(ctx, m.Txid, raw)
			rep.TornBlobs = append(rep.TornBlobs, Torn{Txid: m.Txid, Reason: reason, Why: err.Error(), Repairable: ok})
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

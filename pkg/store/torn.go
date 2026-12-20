package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"
)

// A torn blob is a blob file that is there but is not the Atomic BEEF of
// its transaction: empty, cut short or garbage. With OVERLAY_STORE_BLOB_FSYNC
// off a power loss leaves them: the index rows of an admission reach the disk
// by the WAL's timer, or by the kernel's writeback of the log, while the
// renamed blob file's data may not have (ext4's delayed allocation), so the
// file is there with no bytes. A torn blob is treated as a missing one,
// never served and never fatal:
//
//   - a read that meets one skips the row (it is not handed to a module's
//     restore, a lookup or a peer), counts it
//     (overlay_go_store_blob_torn_total) and repairs it;
//   - the repair, under the transaction's stripe, reads the blob again (an
//     admission may have rewritten it whole meanwhile) and then removes the
//     transaction's unspent rows and the applied record of every topic that
//     held one, so the object is admitted afresh when it comes back. Its
//     spent rows stay (an admission leaves an existing row as is, so they
//     stay spent) and the meta then records no blob; a transaction nothing
//     refers to any more loses its meta. The index is synced, then the file
//     is set aside under <blobs>/torn;
//   - the topics that lost rows have their GASP cursors rewound to the start
//     for every peer, once (GetLastInteraction), so the next pull lists the
//     peers' outputs again and fetches what this host now lacks. A
//     replay-only topic's module compares its own index with the peers', so
//     the rows its restore no longer sees are replayed;
//   - `store check` reports a torn blob apart from an absent one, and
//     `store check -repair -yes` (engine stopped) repairs both.

// errTorn marks a blob that does not parse as its transaction's BEEF.
var errTorn = errors.New("torn blob")

// parseBlob parses raw as txid's BEEF: an empty blob, one that does not
// parse or one that does not hold the transaction is torn.
func parseBlob(raw []byte, txid chainhash.Hash) (*transaction.Beef, error) {
	if len(raw) == 0 {
		return nil, fmt.Errorf("%w: empty", errTorn)
	}
	beef, _, _, err := transaction.ParseBeef(raw)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", errTorn, err)
	}
	if beef == nil || beef.FindTransactionByHash(&txid) == nil {
		return nil, fmt.Errorf("%w: it does not hold the transaction", errTorn)
	}
	return beef, nil
}

// tornMark is the interaction host under which a repair records, per topic,
// when the topic last lost rows to a torn blob; tornMark+peer is when a
// pull from that peer last started over for it. A peer is an origin
// (scheme://host), so neither ever names one.
const tornMark = "torn:"

// Repair is what the repair of one blob did.
type Repair struct {
	Txid chainhash.Hash
	// Why the blob was repaired: torn (and how) or absent.
	Why string
	// Rows are the unspent rows removed, Topics the topics they and the
	// applied records removed were in.
	Rows   int
	Topics []string
	// Meta: the transaction's meta was removed (nothing refers to it any
	// more); otherwise it records no blob.
	Meta bool
	// Quarantined is where the file was set aside ("" when there was none).
	Quarantined string
}

// errBusy: a checkpoint holds the blobs; the repair waits for the next read.
var errBusy = errors.New("store: a checkpoint is running")

// torn handles a torn blob a read met: counted, logged and repaired unless a
// checkpoint holds the blobs (then the next read repairs it). The read
// skips the row either way.
func (s *Store) torn(ctx context.Context, txid chainhash.Hash, why error) {
	rep, err := s.repair(ctx, txid, false, false)
	switch {
	case errors.Is(err, errBusy):
		s.log.Warn("store: torn blob, repair after the checkpoint", "txid", txid.String(), "why", why.Error())
	case err != nil:
		s.log.Error("store: torn blob, repair failed", "txid", txid.String(), "why", why.Error(), "err", err)
	case rep != nil:
		s.m.torn()
		s.log.Warn("store: torn blob set aside, its rows removed for catch-up to admit it again",
			"txid", txid.String(), "why", rep.Why, "topics", rep.Topics, "rows", rep.Rows, "file", rep.Quarantined)
	}
}

// RepairBlobs repairs the torn blobs of txids, and with absent the
// transactions whose meta claims a blob that is not there (store check
// -repair, engine stopped). A blob found whole is left alone.
func (s *Store) RepairBlobs(ctx context.Context, txids []chainhash.Hash, absent bool) ([]Repair, error) {
	var out []Repair
	for _, txid := range txids {
		rep, err := s.repair(ctx, txid, true, absent)
		if err != nil {
			return out, err
		}
		if rep != nil {
			s.m.torn()
			out = append(out, *rep)
		}
	}
	return out, nil
}

// repair is one transaction's repair (see the top of the file). wait: wait
// for a running checkpoint instead of answering errBusy. absent: an absent
// blob the meta claims is repaired too. nil when there was nothing to do.
func (s *Store) repair(ctx context.Context, txid chainhash.Hash, wait, absent bool) (*Repair, error) {
	if wait {
		s.lk.fence.RLock()
	} else if !s.lk.fence.TryRLock() {
		return nil, errBusy
	}
	defer s.lk.fence.RUnlock()
	var rep *Repair
	err := s.lk.striped(txid, func() error {
		raw, err := s.Blobs.Get(ctx, txid)
		if err != nil {
			return err
		}
		var why string
		if raw == nil {
			if !absent {
				return nil
			}
			m, err := s.Index.Tx(ctx, txid)
			if err != nil || m == nil || !m.Blob {
				return err
			}
			why = "absent"
		} else {
			_, perr := parseBlob(raw, txid)
			if perr == nil {
				return nil // written whole since
			}
			why = perr.Error()
		}
		recs, err := s.Index.ByTxid(ctx, txid)
		if err != nil {
			return err
		}
		rep = &Repair{Txid: txid, Why: why}
		topics := map[string]bool{}
		for _, r := range recs {
			if !r.Spent && !topics[r.Topic] {
				topics[r.Topic] = true
				rep.Topics = append(rep.Topics, r.Topic)
			}
		}
		if err := s.lk.writing(func() error {
			tip := s.tip.Load()
			for _, r := range recs {
				if r.Spent {
					continue
				}
				if err := s.Index.Delete(ctx, r.Topic, r.Outpoint, tip); err != nil {
					return err
				}
				rep.Rows++
			}
			now := float64(time.Now().UnixMicro())
			for _, t := range rep.Topics {
				if err := s.Index.DeleteApplied(ctx, txid, t); err != nil {
					return err
				}
				if err := s.Index.SetInteraction(ctx, tornMark, t, now); err != nil {
					return err
				}
			}
			gone, err := s.Index.DeleteTx(ctx, txid)
			if err != nil {
				return err
			}
			if gone != nil {
				rep.Meta = true
				return nil
			}
			return s.Index.SetTxBlob(ctx, txid, false, 0)
		}); err != nil {
			return err
		}
		// The rows go to disk before the file is set aside: a power loss
		// now never leaves a row whose blob was taken away by the repair.
		if err := s.Index.Sync(); err != nil {
			return err
		}
		rep.Quarantined, err = s.Blobs.Quarantine(ctx, txid)
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("store: repair blob %s: %w", txid.String(), err)
	}
	return rep, nil
}

// cursor is a GASP cursor as the syncer is to read it: the start (0) when
// the topic lost rows to a torn blob since the last pull from host started
// over, so the pull lists every output of the peer again.
func (s *Store) cursor(ctx context.Context, host, topic string) (float64, error) {
	since, err := s.Index.Interaction(ctx, host, topic)
	if err != nil || since == 0 {
		return since, err
	}
	mark, err := s.Index.Interaction(ctx, tornMark, topic)
	if err != nil || mark == 0 {
		return since, err
	}
	seen, err := s.Index.Interaction(ctx, tornMark+host, topic)
	if err != nil {
		return since, err
	}
	if seen < mark {
		return 0, nil
	}
	return since, nil
}

// setCursor writes a GASP cursor and, the first time after a topic lost
// rows to a torn blob, records that the pull from host started over.
func (s *Store) setCursor(ctx context.Context, host, topic string, since float64) error {
	mark, err := s.Index.Interaction(ctx, tornMark, topic)
	if err != nil {
		return err
	}
	if mark > 0 {
		seen, err := s.Index.Interaction(ctx, tornMark+host, topic)
		if err != nil {
			return err
		}
		if seen < mark {
			if err := s.Index.SetInteraction(ctx, tornMark+host, topic, mark); err != nil {
				return err
			}
		}
	}
	return s.Index.SetInteraction(ctx, host, topic, since)
}

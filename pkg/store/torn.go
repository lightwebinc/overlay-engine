package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"
)

// A torn blob is a blob file that is there but is not the Atomic BEEF of
// its transaction. With OVERLAY_STORE_BLOB_FSYNC off a power loss leaves
// them: the index rows of an admission reach the disk by the WAL's timer or
// the kernel's writeback of the log, while the renamed blob file's data may
// not have (ext4's delayed allocation), so the file is there with no bytes.
//
// A torn blob is never served and never fatal. Only a blob that is clearly
// torn is ever repaired: empty, all zero bytes, or shorter than the size
// the index recorded for it. Any other blob that does not parse (a bug, a
// format change) is skipped on every read and logged, never repaired: a
// systemic parse failure must not delete rows en masse.
//
// When:
//
//   - Runtime (the engine serves; modules hold state): a read skips a torn
//     blob and changes nothing. A list read (a topic's unspent rows, a
//     transaction's rows) leaves its rows out; a point read (an outpoint,
//     what the engine asks for a spend's previous coins and a GASP node)
//     answers the row without BEEF, as for an absent blob, so a spend of it
//     is recorded. Logged at error (once per txid per tornLogEvery) and
//     counted (overlay_go_store_blob_torn_total{result="skipped"}).
//   - Start (BeginStartup to EndStartup: the modules' restore builds their
//     state from the rows before the engine serves): the clearly torn
//     blobs the restore met are left out of it and repaired at EndStartup,
//     unless there are more than max(16, 1% of the rows read), when the
//     start stops and points to `store check -repair -yes`.
//   - Offline: `store check -repair -yes` (RepairBlobs) repairs every
//     clearly torn blob, and every blob the index claims that is absent.
//
// The repair of one transaction, under its stripe after a second read:
//
//  1. The topics where it has unspent rows are marked: their GASP cursors
//     start over once per peer, so a peer's pull lists the object again.
//  2. Its unspent rows are removed. Spent rows (a topic that retains coins
//     keeps them) stay; the meta records no blob. The applied records all
//     stay: the engine deletes a spent output's row, so the rows left
//     cannot show which outputs were spent, and admitted afresh the engine
//     would tell the modules of every output as new, spent ones too.
//  3. At a start, the object is let in again by the host alone: until it
//     is applied again, the topic answers "not applied" for it, and its
//     manager's answer is cut to the outputs whose rows were removed
//     (Readmit; pkg/module), so no module is told of an output it saw
//     spent. This is kept in memory: an engine stopped before the object
//     comes back keeps it out for good (a duplicate), never in wrongly.
//     `store check -repair` (offline) does steps 1, 2 and 4 only: the
//     objects stay out until the topic is levelled again (storage.md).
//  4. The index is synced, then the file is moved to <blobs>/torn/.

// errTorn marks a blob that does not parse as its transaction's BEEF.
var errTorn = errors.New("torn blob")

// Torn blob reasons (the reason label of overlay_go_store_blob_torn_total).
const (
	TornEmpty       = "empty"       // zero length
	TornZeros       = "zeros"       // all zero bytes
	TornShort       = "short"       // shorter than the size the index recorded
	TornUnparseable = "unparseable" // anything else: never repaired
	tornAbsent      = "absent"      // check -repair only: the file is not there
)

// ErrTornBreaker stops a start that met too many torn blobs to repair.
var ErrTornBreaker = errors.New("store: too many torn blobs to repair at start")

// tornLogEvery bounds the error log of one txid's torn blob.
const tornLogEvery = 10 * time.Minute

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

// tornReason says why a blob that does not parse is torn, and whether it
// is clearly torn (repairable).
func (s *Store) tornReason(ctx context.Context, txid chainhash.Hash, raw []byte) (string, bool) {
	switch {
	case len(raw) == 0:
		return TornEmpty, true
	case len(bytes.Trim(raw, "\x00")) == 0:
		return TornZeros, true
	}
	if m, err := s.Index.Tx(ctx, txid); err == nil && m != nil && m.BlobBytes > 0 && uint64(len(raw)) < m.BlobBytes {
		return TornShort, true
	}
	return TornUnparseable, false
}

// BlobState reads txid's blob: its BEEF when whole; otherwise the reason it
// is torn ("" when absent) and whether a repair would take it.
func (s *Store) BlobState(ctx context.Context, txid chainhash.Hash) (beef *transaction.Beef, reason string, repairable bool, err error) {
	raw, err := s.Blobs.Get(ctx, txid)
	if err != nil || raw == nil {
		return nil, "", false, err
	}
	beef, perr := parseBlob(raw, txid)
	if perr == nil {
		return beef, "", false, nil
	}
	reason, repairable = s.tornReason(ctx, txid, raw)
	return nil, reason, repairable, nil
}

// tornState is the store's record of torn blobs met: those to repair at
// the end of the start and when each was last logged.
type tornState struct {
	mu      sync.Mutex
	pending map[chainhash.Hash]string
	logged  map[chainhash.Hash]time.Time
	readmit map[readmitRef][]uint32
}

// tornRead records a torn blob a read met: kept for the repair at the end
// of the start when it is clearly torn and the start is on; otherwise
// skipped, counted and logged.
func (s *Store) tornRead(txid chainhash.Hash, reason string, repairable bool, why error) {
	if repairable && s.startup.Load() {
		s.tb.mu.Lock()
		if s.tb.pending == nil {
			s.tb.pending = map[chainhash.Hash]string{}
		}
		s.tb.pending[txid] = reason
		s.tb.mu.Unlock()
		return
	}
	s.m.torn(reason, "skipped")
	now := time.Now()
	s.tb.mu.Lock()
	if s.tb.logged == nil || len(s.tb.logged) > 10_000 {
		s.tb.logged = map[chainhash.Hash]time.Time{}
	}
	last, ok := s.tb.logged[txid]
	logIt := !ok || now.Sub(last) >= tornLogEvery
	if logIt {
		s.tb.logged[txid] = now
	}
	s.tb.mu.Unlock()
	if logIt {
		s.log.Error("store: torn blob skipped, not served",
			"txid", txid.String(), "reason", reason, "repairable", repairable, "why", why.Error(),
			"repair", "at the next start, or store check -repair -yes with the engine stopped")
	}
}

// BeginStartup opens the start: the clearly torn blobs reads meet are kept
// for EndStartup to repair. The host calls it before its modules restore.
func (s *Store) BeginStartup() {
	s.startRows.Store(0)
	s.startup.Store(true)
}

// EndStartup closes the start (the modules' state is built, the engine is
// about to serve) and repairs the torn blobs the start met, unless they are
// more than max(16, 1% of the rows read): then nothing is repaired and the
// answer wraps ErrTornBreaker.
func (s *Store) EndStartup(ctx context.Context) (int, error) {
	if !s.startup.CompareAndSwap(true, false) {
		return 0, nil
	}
	s.tb.mu.Lock()
	pending := s.tb.pending
	s.tb.pending = nil
	s.tb.mu.Unlock()
	if len(pending) == 0 {
		return 0, nil
	}
	rows := s.startRows.Load()
	limit := max(16, rows/100)
	if int64(len(pending)) > limit {
		for _, reason := range pending {
			s.m.torn(reason, "skipped")
		}
		return 0, fmt.Errorf("%w: %d torn blobs among %d rows read (more than %d): stop the engine, run `overlay-engine store check` and, when the torn blobs are what a power loss leaves, `overlay-engine store check -repair -yes`, then start it again",
			ErrTornBreaker, len(pending), rows, limit)
	}
	n := 0
	for txid := range pending {
		rep, err := s.repair(ctx, txid, false, true)
		if err != nil {
			return n, err
		}
		if rep == nil {
			continue
		}
		n++
		s.m.torn(rep.Reason, "repaired")
		s.log.Warn("store: torn blob repaired at start: set aside, its unspent rows removed for catch-up or replay to admit them again",
			"txid", txid.String(), "reason", rep.Reason, "topics", rep.Topics, "rows", rep.Rows, "file", rep.Quarantined)
	}
	return n, nil
}

// Repair is what the repair of one blob did.
type Repair struct {
	Txid chainhash.Hash
	// Reason the blob was repaired: a torn reason, or absent.
	Reason string
	// Rows are the unspent rows removed, Topics the topics they were in.
	Rows   int
	Topics []string
	// Readmit: the topics let the object in again (a start); otherwise it
	// stays out until the topic is levelled again (store check -repair).
	Readmit bool
	// Meta: the transaction's meta was removed (nothing refers to it any
	// more); otherwise it records no blob.
	Meta bool
	// Quarantined is where the file was set aside ("" when there was none).
	Quarantined string
}

// RepairBlobs repairs txids' clearly torn blobs and, with absent, the
// transactions whose meta claims a blob that is not there (store check
// -repair, engine stopped; nothing is let in again). A whole blob, or one
// torn some other way, is left alone.
func (s *Store) RepairBlobs(ctx context.Context, txids []chainhash.Hash, absent bool) ([]Repair, error) {
	var out []Repair
	for _, txid := range txids {
		rep, err := s.repair(ctx, txid, absent, false)
		if err != nil {
			return out, err
		}
		if rep != nil {
			s.m.torn(rep.Reason, "repaired")
			out = append(out, *rep)
		}
	}
	return out, nil
}

// repairStep, when set (tests), runs after each step of a repair; an error
// ends the repair there, as a crash would.
var repairStep func(step string) error

func step(name string) error {
	if repairStep == nil {
		return nil
	}
	return repairStep(name)
}

// readmitRef names one object a topic may admit again.
type readmitRef struct {
	txid  chainhash.Hash
	topic string
}

// Readmit answers the outputs of txid that topic may admit again after a
// torn blob's repair at this start, and whether the object is let in
// again at all (torn.go). pkg/module cuts the topic manager's answer to
// them.
func (s *Store) Readmit(txid chainhash.Hash, topic string) ([]uint32, bool) {
	s.tb.mu.Lock()
	defer s.tb.mu.Unlock()
	v, ok := s.tb.readmit[readmitRef{txid, topic}]
	return v, ok
}

// readmitted ends the readmission of txid in topic: it is applied again.
func (s *Store) readmitted(txid chainhash.Hash, topic string) {
	s.tb.mu.Lock()
	delete(s.tb.readmit, readmitRef{txid, topic})
	s.tb.mu.Unlock()
}

// repair is one transaction's repair (see the top of the file); nil when
// there was nothing to do. absent: an absent blob the meta claims is
// repaired too. readmit: let the object in again (a start).
func (s *Store) repair(ctx context.Context, txid chainhash.Hash, absent, readmit bool) (*Repair, error) {
	s.lk.fence.RLock()
	defer s.lk.fence.RUnlock()
	var rep *Repair
	err := s.lk.striped(txid, func() error {
		raw, err := s.Blobs.Get(ctx, txid)
		if err != nil {
			return err
		}
		var reason string
		if raw == nil {
			if !absent {
				return nil
			}
			m, err := s.Index.Tx(ctx, txid)
			if err != nil || m == nil || !m.Blob {
				return err
			}
			reason = tornAbsent
		} else {
			if _, perr := parseBlob(raw, txid); perr == nil {
				return nil // written whole since
			}
			var ok bool
			if reason, ok = s.tornReason(ctx, txid, raw); !ok {
				return nil // not clearly torn: never repaired
			}
		}
		recs, err := s.Index.ByTxid(ctx, txid)
		if err != nil {
			return err
		}
		rep = &Repair{Txid: txid, Reason: reason, Readmit: readmit}
		live := map[string][]uint32{}
		for _, r := range recs {
			if r.Spent {
				continue
			}
			if _, ok := live[r.Topic]; !ok {
				rep.Topics = append(rep.Topics, r.Topic)
			}
			live[r.Topic] = append(live[r.Topic], r.Outpoint.Index)
		}
		// 1. The topics' marks, before the rows: a repair cut short leaves
		// rows the next start or check finds again.
		if readmit && len(rep.Topics) > 0 {
			if err := s.lk.writing(func() error {
				now := float64(time.Now().UnixMicro())
				for _, t := range rep.Topics {
					if err := s.Index.SetInteraction(ctx, tornMark, t, now); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				return err
			}
		}
		if err := step("mark"); err != nil {
			return err
		}
		// 2. The unspent rows, then the meta.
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
		if err := step("rows"); err != nil {
			return err
		}
		// 3. Let it in again.
		if readmit {
			s.tb.mu.Lock()
			if s.tb.readmit == nil {
				s.tb.readmit = map[readmitRef][]uint32{}
			}
			for t, vouts := range live {
				s.tb.readmit[readmitRef{txid, t}] = vouts
			}
			s.tb.mu.Unlock()
		}
		// 4. The rows on the disk before the file goes.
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

// tornMark is the interaction host under which a repair records, per topic,
// when the topic last had an object to admit again; tornMark+peer is the
// mark a pull from that peer last started over for. A peer is an origin
// (scheme://host), so neither ever names one.
const tornMark = "torn:"

// cursor is a GASP cursor as the syncer is to read it: the start (0) when
// the topic was marked since the last pull from host started over, so the
// pull lists every output of the peer again. The mark read is kept for
// setCursor: the pull that began now is the one that started over.
func (s *Store) cursor(ctx context.Context, host, topic string) (float64, error) {
	since, err := s.Index.Interaction(ctx, host, topic)
	if err != nil {
		return 0, err
	}
	mark, err := s.Index.Interaction(ctx, tornMark, topic)
	if err != nil {
		return 0, err
	}
	key := host + "\x00" + topic
	if mark == 0 {
		s.pulls.Delete(key)
		return since, nil
	}
	seen, err := s.Index.Interaction(ctx, tornMark+host, topic)
	if err != nil {
		return 0, err
	}
	if seen >= mark {
		s.pulls.Delete(key)
		return since, nil
	}
	s.pulls.Store(key, mark)
	return 0, nil
}

// setCursor writes a GASP cursor and, for a pull that started over,
// records the mark it started over for (read when it began: a mark set
// since stays unseen, so the next pull starts over again).
func (s *Store) setCursor(ctx context.Context, host, topic string, since float64) error {
	if v, ok := s.pulls.LoadAndDelete(host + "\x00" + topic); ok {
		if mark, ok := v.(float64); ok {
			if err := s.Index.SetInteraction(ctx, tornMark+host, topic, mark); err != nil {
				return err
			}
		}
	}
	return s.Index.SetInteraction(ctx, host, topic, since)
}

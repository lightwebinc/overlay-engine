package store

import (
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"
	_ "modernc.org/sqlite" // the sqlite driver
)

// sqliteIndex is the TypeScript KnexStorage shape on rowid tables: outputs,
// transactions (a pointer to the blob, not the bytes), applied_transactions,
// host_sync_state, plus meta. WAL, synchronous=NORMAL (durable to the OS at
// commit, fsync at checkpoint: loss bounded to the WAL window on power loss,
// none on a process crash). One writer, serialized here, so the busy handler
// is never what a caller waits on.
type sqliteIndex struct {
	db *sql.DB
	mu sync.Mutex
	m  *storeMetrics
}

const sqliteSchema = `
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS outputs (
  topic TEXT NOT NULL, txid BLOB NOT NULL, vout INTEGER NOT NULL,
  score INTEGER NOT NULL, spent INTEGER NOT NULL DEFAULT 0, spend_txid BLOB,
  block_height INTEGER NOT NULL DEFAULT 0, block_idx INTEGER NOT NULL DEFAULT 0,
  merkle_root BLOB, merkle_state INTEGER NOT NULL DEFAULT 0,
  consumed BLOB, consumed_by BLOB, ancillary BLOB,
  PRIMARY KEY (topic, txid, vout));
CREATE INDEX IF NOT EXISTS idx_outputs_topic_spent_score ON outputs (topic, spent, score);
CREATE INDEX IF NOT EXISTS idx_outputs_txid ON outputs (txid);
CREATE INDEX IF NOT EXISTS idx_outputs_topic_state ON outputs (topic, merkle_state);
CREATE INDEX IF NOT EXISTS idx_outputs_topic_height ON outputs (topic, block_height);
CREATE TABLE IF NOT EXISTS transactions (
  txid BLOB PRIMARY KEY, blob INTEGER NOT NULL DEFAULT 0, blob_bytes INTEGER NOT NULL DEFAULT 0,
  all_spent INTEGER NOT NULL DEFAULT 0, proven_height INTEGER NOT NULL DEFAULT 0, deleted_height INTEGER NOT NULL DEFAULT 0);
CREATE INDEX IF NOT EXISTS idx_transactions_candidates ON transactions (all_spent, blob);
CREATE TABLE IF NOT EXISTS applied_transactions (txid BLOB NOT NULL, topic TEXT NOT NULL, at INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (txid, topic));
CREATE TABLE IF NOT EXISTS host_sync_state (host TEXT NOT NULL, topic TEXT NOT NULL, since REAL NOT NULL, PRIMARY KEY (host, topic));
CREATE TABLE IF NOT EXISTS readmit (txid BLOB NOT NULL, topic TEXT NOT NULL, vouts BLOB NOT NULL, PRIMARY KEY (txid, topic));
`

func openSQLite(ctx context.Context, path string, cfg Config) (*sqliteIndex, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return nil, fmt.Errorf("store: %w", err)
	}
	cacheMB := cfg.CacheMB
	if cacheMB <= 0 {
		cacheMB = 256
	}
	dsn := fmt.Sprintf("file:%s?_txlock=immediate&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=busy_timeout(30000)&_pragma=cache_size(-%d)&_pragma=foreign_keys(0)",
		path, cacheMB*1024)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("store: open sqlite %s: %w", path, err)
	}
	db.SetMaxOpenConns(8)
	db.SetConnMaxLifetime(0)
	if _, err := db.ExecContext(ctx, sqliteSchema); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("store: sqlite schema: %w", err)
	}
	if err := migrateSQLite(ctx, db); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("store: sqlite migration: %w", err)
	}
	// The planner needs statistics once rows exist (storebench finding).
	if _, err := db.ExecContext(ctx, `ANALYZE`); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("store: sqlite analyze: %w", err)
	}
	return &sqliteIndex{db: db, m: newStoreMetrics(cfg.Metrics)}, nil
}

func (s *sqliteIndex) Close() error {
	_, _ = s.db.Exec(`PRAGMA optimize`)
	_, _ = s.db.Exec(`PRAGMA wal_checkpoint(TRUNCATE)`)
	return s.db.Close()
}

// Sync: a WAL checkpoint fsyncs everything committed so far.
func (s *sqliteIndex) Sync() error {
	start := time.Now()
	_, err := s.db.Exec(`PRAGMA wal_checkpoint(PASSIVE)`)
	s.m.walSync(time.Since(start))
	return err
}

func (s *sqliteIndex) Meta(ctx context.Context) (*Meta, error) {
	m := &Meta{}
	n := 0
	for _, kv := range []struct {
		k string
		v *string
	}{{"network", &m.Network}, {"genesis", &m.Genesis}, {"created", &m.Created}} {
		err := s.db.QueryRowContext(ctx, `SELECT value FROM meta WHERE key = ?`, kv.k).Scan(kv.v)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return nil, err
		}
		n++
	}
	if n == 0 {
		return nil, nil
	}
	return m, nil
}

func (s *sqliteIndex) SetMeta(ctx context.Context, m Meta) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.tx(ctx, func(tx *sql.Tx) error {
		for k, v := range map[string]string{"network": m.Network, "genesis": m.Genesis, "created": m.Created} {
			if _, err := tx.ExecContext(ctx, `INSERT OR REPLACE INTO meta (key, value) VALUES (?, ?)`, k, v); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *sqliteIndex) tx(ctx context.Context, fn func(tx *sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if err := fn(tx); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

const recordCols = `topic, txid, vout, score, spent, spend_txid, block_height, block_idx, merkle_root, merkle_state, consumed, consumed_by, ancillary`

type rowScanner interface{ Scan(dest ...any) error }

func scanRecord(rs rowScanner) (*Record, error) {
	var (
		r                                    Record
		txid, spend, root, cons, consBy, anc []byte
		spent                                int
		score, height, idx                   int64
		state                                int
		errs                                 error
	)
	if err := rs.Scan(&r.Topic, &txid, &r.Outpoint.Index, &score, &spent, &spend, &height, &idx, &root, &state, &cons, &consBy, &anc); err != nil {
		return nil, err
	}
	copy(r.Outpoint.Txid[:], txid)
	r.Score = uint64(score)        //nolint:gosec // stored from a uint64 that fits int64
	r.BlockHeight = uint32(height) //nolint:gosec // bounded on write
	r.BlockIdx = uint64(idx)       //nolint:gosec // stored from a uint64
	r.MerkleState = uint8(state)   //nolint:gosec // bounded on write
	r.Spent = spent == 1
	if len(spend) == 32 {
		var h chainhash.Hash
		copy(h[:], spend)
		r.SpendTxid = &h
	}
	if len(root) == 32 {
		var h chainhash.Hash
		copy(h[:], root)
		r.MerkleRoot = &h
	}
	var err error
	r.OutputsConsumed, err = unpackOutpoints(cons)
	errs = errors.Join(errs, err)
	r.ConsumedBy, err = unpackOutpoints(consBy)
	errs = errors.Join(errs, err)
	r.AncillaryTxids, err = unpackHashes(anc)
	errs = errors.Join(errs, err)
	return &r, errs
}

func (s *sqliteIndex) query(ctx context.Context, q string, args ...any) ([]*Record, error) {
	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []*Record
	for rows.Next() {
		r, err := scanRecord(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *sqliteIndex) Get(ctx context.Context, op transaction.Outpoint, topic *string) ([]*Record, error) {
	if topic != nil {
		return s.query(ctx, `SELECT `+recordCols+` FROM outputs WHERE topic = ? AND txid = ? AND vout = ?`, *topic, op.Txid[:], op.Index)
	}
	return s.query(ctx, `SELECT `+recordCols+` FROM outputs WHERE txid = ? AND vout = ? ORDER BY topic`, op.Txid[:], op.Index)
}

func (s *sqliteIndex) ByTxid(ctx context.Context, txid chainhash.Hash) ([]*Record, error) {
	return s.query(ctx, `SELECT `+recordCols+` FROM outputs WHERE txid = ? ORDER BY topic, vout`, txid[:])
}

func (s *sqliteIndex) Scan(ctx context.Context, topic string, since uint64, limit uint32, spent *bool) ([]*Record, error) {
	lim := int64(-1)
	if limit > 0 {
		lim = int64(limit)
	}
	if spent == nil {
		return s.query(ctx, `SELECT `+recordCols+` FROM outputs WHERE topic = ? ORDER BY txid, vout LIMIT ?`, topic, lim)
	}
	return s.query(ctx, `SELECT `+recordCols+` FROM outputs WHERE topic = ? AND spent = ? AND score >= ? ORDER BY score, txid, vout LIMIT ?`,
		topic, boolByte(*spent), int64(since), lim) //nolint:gosec // scores are microseconds, far below int64
}

func (s *sqliteIndex) ByMerkleState(ctx context.Context, topic string, state uint8, limit uint32) ([]transaction.Outpoint, error) {
	lim := int64(-1)
	if limit > 0 {
		lim = int64(limit)
	}
	rows, err := s.db.QueryContext(ctx, `SELECT txid, vout FROM outputs WHERE topic = ? AND merkle_state = ? ORDER BY txid, vout LIMIT ?`, topic, state, lim)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []transaction.Outpoint
	for rows.Next() {
		var txid []byte
		var op transaction.Outpoint
		if err := rows.Scan(&txid, &op.Index); err != nil {
			return nil, err
		}
		copy(op.Txid[:], txid)
		out = append(out, op)
	}
	return out, rows.Err()
}

func (s *sqliteIndex) AtHeight(ctx context.Context, topic string, height uint32) ([]*Record, error) {
	return s.query(ctx, `SELECT `+recordCols+` FROM outputs WHERE topic = ? AND block_height = ?`, topic, height)
}

func (s *sqliteIndex) Insert(ctx context.Context, recs []*Record, txm *TxMeta) error {
	for _, r := range recs {
		if err := validTopic(r.Topic); err != nil {
			return err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.tx(ctx, func(tx *sql.Tx) error {
		for _, r := range recs {
			var spend, root []byte
			if r.SpendTxid != nil {
				spend = r.SpendTxid[:]
			}
			if r.MerkleRoot != nil {
				root = r.MerkleRoot[:]
			}
			if _, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO outputs (`+recordCols+`) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)`,
				r.Topic, r.Outpoint.Txid[:], r.Outpoint.Index, int64(r.Score), boolByte(r.Spent), spend, r.BlockHeight, int64(r.BlockIdx), //nolint:gosec // bounded
				root, r.MerkleState, packOutpoints(r.OutputsConsumed), packOutpoints(r.ConsumedBy), packHashes(r.AncillaryTxids)); err != nil {
				return err
			}
		}
		if txm == nil {
			return nil
		}
		if txm.Blob {
			_, err := tx.ExecContext(ctx, `INSERT INTO transactions (txid, blob, blob_bytes, all_spent) VALUES (?, 1, ?, 0)
				ON CONFLICT(txid) DO UPDATE SET blob = 1, blob_bytes = excluded.blob_bytes, all_spent = CASE WHEN ? THEN 0 ELSE all_spent END`,
				txm.Txid[:], int64(txm.BlobBytes), len(recs) > 0) //nolint:gosec // sizes fit
			return err
		}
		_, err := tx.ExecContext(ctx, `INSERT INTO transactions (txid, blob, blob_bytes, all_spent) VALUES (?, 0, 0, 0)
			ON CONFLICT(txid) DO UPDATE SET all_spent = CASE WHEN ? THEN 0 ELSE all_spent END`, txm.Txid[:], len(recs) > 0)
		return err
	})
}

func (s *sqliteIndex) Delete(ctx context.Context, topic string, op transaction.Outpoint, tip uint32) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.tx(ctx, func(tx *sql.Tx) error {
		rows, err := s.query(ctx, `SELECT `+recordCols+` FROM outputs WHERE topic = ? AND txid = ? AND vout = ?`, topic, op.Txid[:], op.Index)
		if err != nil || len(rows) == 0 {
			return err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM outputs WHERE topic = ? AND txid = ? AND vout = ?`, topic, op.Txid[:], op.Index); err != nil {
			return err
		}
		var left int
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM outputs WHERE txid = ?`, op.Txid[:]).Scan(&left); err != nil {
			return err
		}
		if left > 0 {
			return nil
		}
		m := &TxMeta{}
		lastRowRemoved(m, rows[0], tip)
		_, err = tx.ExecContext(ctx, `UPDATE transactions SET all_spent = 1, proven_height = MAX(proven_height, ?),
			deleted_height = CASE WHEN deleted_height = 0 THEN ? ELSE deleted_height END WHERE txid = ?`, m.ProvenHeight, m.DeletedHeight, op.Txid[:])
		return err
	})
}

func (s *sqliteIndex) MarkSpent(ctx context.Context, topic string, ops []transaction.Outpoint, spendTxid chainhash.Hash) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.tx(ctx, func(tx *sql.Tx) error {
		seen := map[chainhash.Hash]bool{}
		for _, op := range ops {
			if _, err := tx.ExecContext(ctx, `UPDATE outputs SET spent = 1, spend_txid = ? WHERE topic = ? AND txid = ? AND vout = ? AND spent = 0`,
				spendTxid[:], topic, op.Txid[:], op.Index); err != nil {
				return err
			}
			seen[op.Txid] = true
		}
		for txid := range seen {
			if _, err := tx.ExecContext(ctx, `UPDATE transactions SET all_spent = 1 WHERE txid = ?
				AND NOT EXISTS (SELECT 1 FROM outputs WHERE txid = ? AND spent = 0)
				AND EXISTS (SELECT 1 FROM outputs WHERE txid = ?)`, txid[:], txid[:], txid[:]); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *sqliteIndex) SetConsumedBy(ctx context.Context, topic string, op transaction.Outpoint, consumedBy []transaction.Outpoint) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.ExecContext(ctx, `UPDATE outputs SET consumed_by = ? WHERE topic = ? AND txid = ? AND vout = ?`, packOutpoints(consumedBy), topic, op.Txid[:], op.Index)
	return err
}

func (s *sqliteIndex) SetBlock(ctx context.Context, topic string, op transaction.Outpoint, height uint32, idx uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.ExecContext(ctx, `UPDATE outputs SET block_height = ?, block_idx = ? WHERE topic = ? AND txid = ? AND vout = ?`, height, int64(idx), topic, op.Txid[:], op.Index) //nolint:gosec // fits
	return err
}

func (s *sqliteIndex) SetMerkleRoot(ctx context.Context, txid chainhash.Hash, root *chainhash.Hash, height uint32, idx uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if root == nil {
		_, err := s.db.ExecContext(ctx, `UPDATE outputs SET merkle_root = NULL WHERE txid = ?`, txid[:])
		return err
	}
	_, err := s.db.ExecContext(ctx, `UPDATE outputs SET merkle_root = ?, block_height = ?, block_idx = ? WHERE txid = ?`, root[:], height, int64(idx), txid[:]) //nolint:gosec // fits
	return err
}

func (s *sqliteIndex) SetMerkleStates(ctx context.Context, updates []StateUpdate) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.tx(ctx, func(tx *sql.Tx) error {
		for _, u := range updates {
			if _, err := tx.ExecContext(ctx, `UPDATE outputs SET merkle_state = ? WHERE topic = ? AND txid = ? AND vout = ?`, u.State, u.Topic, u.Outpoint.Txid[:], u.Outpoint.Index); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *sqliteIndex) PutApplied(ctx context.Context, txid chainhash.Hash, topic string) error {
	if err := validTopic(topic); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.ExecContext(ctx, `INSERT OR IGNORE INTO applied_transactions (txid, topic, at) VALUES (?, ?, ?)`, txid[:], topic, int64(nowMicros())) //nolint:gosec // microseconds fit
	return err
}

func (s *sqliteIndex) DeleteApplied(ctx context.Context, txid chainhash.Hash, topic string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.ExecContext(ctx, `DELETE FROM applied_transactions WHERE txid = ? AND topic = ?`, txid[:], topic)
	return err
}

func (s *sqliteIndex) Applied(ctx context.Context, topic string) ([]chainhash.Hash, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT txid FROM applied_transactions WHERE topic = ? ORDER BY txid`, topic)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []chainhash.Hash
	for rows.Next() {
		var b []byte
		if err := rows.Scan(&b); err != nil {
			return nil, err
		}
		var txid chainhash.Hash
		copy(txid[:], b)
		out = append(out, txid)
	}
	return out, rows.Err()
}

func (s *sqliteIndex) HasApplied(ctx context.Context, txid chainhash.Hash, topic string) (bool, error) {
	var n int
	err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM applied_transactions WHERE txid = ? AND topic = ?`, txid[:], topic).Scan(&n)
	return n > 0, err
}

func (s *sqliteIndex) PutReadmit(ctx context.Context, txid chainhash.Hash, topic string, vouts []uint32) error {
	v := make([]byte, 0, 4*len(vouts))
	for _, o := range vouts {
		v = binary.BigEndian.AppendUint32(v, o)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.ExecContext(ctx, `INSERT OR REPLACE INTO readmit (txid, topic, vouts) VALUES (?, ?, ?)`, txid[:], topic, v)
	return err
}

func (s *sqliteIndex) DeleteReadmit(ctx context.Context, txid chainhash.Hash, topic string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.ExecContext(ctx, `DELETE FROM readmit WHERE txid = ? AND topic = ?`, txid[:], topic)
	return err
}

func (s *sqliteIndex) Readmits(ctx context.Context, fn func(txid chainhash.Hash, topic string, vouts []uint32) error) error {
	rows, err := s.db.QueryContext(ctx, `SELECT txid, topic, vouts FROM readmit`)
	if err != nil {
		return err
	}
	type rec struct {
		txid  chainhash.Hash
		topic string
		vouts []uint32
	}
	var all []rec
	for rows.Next() {
		var id, v []byte
		var r rec
		if err := rows.Scan(&id, &r.topic, &v); err != nil {
			_ = rows.Close()
			return err
		}
		if len(id) != 32 || len(v)%4 != 0 {
			_ = rows.Close()
			return errors.New("store: malformed readmission record")
		}
		copy(r.txid[:], id)
		for i := 0; i < len(v); i += 4 {
			r.vouts = append(r.vouts, binary.BigEndian.Uint32(v[i:]))
		}
		all = append(all, r)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return err
	}
	for _, r := range all {
		if err := fn(r.txid, r.topic, r.vouts); err != nil {
			return err
		}
	}
	return nil
}

func (s *sqliteIndex) SetInteraction(ctx context.Context, host, topic string, since float64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.ExecContext(ctx, `INSERT OR REPLACE INTO host_sync_state (host, topic, since) VALUES (?, ?, ?)`, host, topic, since)
	return err
}

func (s *sqliteIndex) Interaction(ctx context.Context, host, topic string) (float64, error) {
	var since float64
	err := s.db.QueryRowContext(ctx, `SELECT since FROM host_sync_state WHERE host = ? AND topic = ?`, host, topic).Scan(&since)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return since, err
}

func (s *sqliteIndex) Tx(ctx context.Context, txid chainhash.Hash) (*TxMeta, error) {
	m := TxMeta{Txid: txid}
	var blob, all int
	var size int64
	err := s.db.QueryRowContext(ctx, `SELECT blob, blob_bytes, all_spent, proven_height, deleted_height FROM transactions WHERE txid = ?`, txid[:]).
		Scan(&blob, &size, &all, &m.ProvenHeight, &m.DeletedHeight)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	m.Blob, m.BlobBytes, m.AllSpent = blob == 1, uint64(size), all == 1 //nolint:gosec // non-negative
	return &m, nil
}

func (s *sqliteIndex) SetTxBlob(ctx context.Context, txid chainhash.Hash, present bool, size uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !present {
		size = 0
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO transactions (txid, blob, blob_bytes, all_spent) VALUES (?, ?, ?, 0)
		ON CONFLICT(txid) DO UPDATE SET blob = excluded.blob, blob_bytes = excluded.blob_bytes`, txid[:], boolByte(present), int64(size)) //nolint:gosec // fits
	return err
}

func (s *sqliteIndex) RetentionCandidates(ctx context.Context, maxHeight uint32, limit int) ([]chainhash.Hash, error) {
	if limit <= 0 {
		limit = -1
	}
	rows, err := s.db.QueryContext(ctx, `SELECT t.txid FROM transactions t WHERE t.all_spent = 1 AND t.blob = 1 AND (
		(NOT EXISTS (SELECT 1 FROM outputs o WHERE o.txid = t.txid)
			AND ((t.proven_height > 0 AND t.proven_height <= ?) OR (t.deleted_height > 0 AND t.deleted_height <= ?)))
		OR (EXISTS (SELECT 1 FROM outputs o WHERE o.txid = t.txid)
			AND NOT EXISTS (SELECT 1 FROM outputs o WHERE o.txid = t.txid
				AND (o.spent = 0 OR o.block_height = 0 OR o.block_height > ? OR o.merkle_state NOT IN (1, 3)))))
		LIMIT ?`, maxHeight, maxHeight, maxHeight, limit)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []chainhash.Hash
	for rows.Next() {
		var b []byte
		if err := rows.Scan(&b); err != nil {
			return nil, err
		}
		var h chainhash.Hash
		copy(h[:], b)
		out = append(out, h)
	}
	return out, rows.Err()
}

func (s *sqliteIndex) Txs(ctx context.Context, fn func(TxMeta) error) error {
	rows, err := s.db.QueryContext(ctx, `SELECT txid, blob, blob_bytes, all_spent, proven_height, deleted_height FROM transactions ORDER BY txid`)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var b []byte
		var blob, all int
		var size int64
		m := TxMeta{}
		if err := rows.Scan(&b, &blob, &size, &all, &m.ProvenHeight, &m.DeletedHeight); err != nil {
			return err
		}
		m.Blob, m.BlobBytes, m.AllSpent = blob == 1, uint64(size), all == 1 //nolint:gosec // non-negative
		copy(m.Txid[:], b)
		if err := fn(m); err != nil {
			return err
		}
	}
	return rows.Err()
}

func (s *sqliteIndex) Topics(ctx context.Context) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT DISTINCT topic FROM outputs ORDER BY topic`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var t string
		if err := rows.Scan(&t); err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

func (s *sqliteIndex) Stats(ctx context.Context) (Stats, error) {
	st := Stats{Backend: "sqlite", Topics: map[string]TopicStats{}}
	rows, err := s.db.QueryContext(ctx, `SELECT topic, COUNT(*), SUM(CASE WHEN spent = 0 THEN 1 ELSE 0 END) FROM outputs GROUP BY topic`)
	if err != nil {
		return st, err
	}
	for rows.Next() {
		var t string
		var n, u int64
		if err := rows.Scan(&t, &n, &u); err != nil {
			_ = rows.Close()
			return st, err
		}
		st.Topics[t] = TopicStats{Outputs: uint64(n), Unspent: uint64(u)} //nolint:gosec // counts
	}
	_ = rows.Close()
	if err := rows.Err(); err != nil {
		return st, err
	}
	var tx, blob, bytes, cand, applied int64
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*), COALESCE(SUM(blob),0), COALESCE(SUM(blob_bytes),0), COALESCE(SUM(CASE WHEN blob = 1 AND all_spent = 1 THEN 1 ELSE 0 END),0) FROM transactions`).
		Scan(&tx, &blob, &bytes, &cand); err != nil {
		return st, err
	}
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM applied_transactions`).Scan(&applied); err != nil {
		return st, err
	}
	st.Transactions, st.WithBlob, st.BlobBytes, st.Candidates, st.Applied = uint64(tx), uint64(blob), uint64(bytes), uint64(cand), uint64(applied) //nolint:gosec // counts
	return st, nil
}

func (s *sqliteIndex) Tip(ctx context.Context) (uint32, error) {
	var v string
	err := s.db.QueryRowContext(ctx, `SELECT value FROM meta WHERE key = 'tip'`).Scan(&v)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	n, err := strconv.ParseUint(v, 10, 32)
	return uint32(n), err //nolint:gosec // parsed with 32 bits
}

func (s *sqliteIndex) SetTip(ctx context.Context, height uint32) error {
	cur, err := s.Tip(ctx)
	if err != nil || height <= cur {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err = s.db.ExecContext(ctx, `INSERT OR REPLACE INTO meta (key, value) VALUES ('tip', ?)`, strconv.FormatUint(uint64(height), 10))
	return err
}

// Checkpoint writes dir/index.db with VACUUM INTO (a consistent copy).
func (s *sqliteIndex) Checkpoint(ctx context.Context, dir string) error {
	if err := ensureAbsent(dir); err != nil {
		return err
	}
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return err
	}
	_, err := s.db.ExecContext(ctx, `VACUUM INTO ?`, filepath.Join(dir, "index.db"))
	return err
}

package store

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"slices"

	"github.com/bsv-blockchain/go-sdk/chainhash"
)

// Maintenance of the SQLite index (prune.go, gc.go). applied_transactions
// keeps the time a record was written (column at, microseconds) from
// overlay-engine v0.12.0; a record written before has 0.

// migrateSQLite adds what an index created by an older engine lacks.
func migrateSQLite(ctx context.Context, db *sql.DB) error {
	rows, err := db.QueryContext(ctx, `PRAGMA table_info(applied_transactions)`)
	if err != nil {
		return err
	}
	has := false
	for rows.Next() {
		var (
			cid, notnull, pk int
			name, typ        string
			def              sql.NullString
		)
		if err := rows.Scan(&cid, &name, &typ, &notnull, &def, &pk); err != nil {
			_ = rows.Close()
			return err
		}
		if name == "at" {
			has = true
		}
	}
	_ = rows.Close()
	if err := rows.Err(); err != nil || has {
		return err
	}
	_, err = db.ExecContext(ctx, `ALTER TABLE applied_transactions ADD COLUMN at INTEGER NOT NULL DEFAULT 0`)
	return err
}

func (s *sqliteIndex) Flush() error {
	_, err := s.db.Exec(`PRAGMA wal_checkpoint(PASSIVE)`)
	return err
}

func (s *sqliteIndex) Rows(ctx context.Context, topic string, fn func(*Record) error) error {
	rows, err := s.db.QueryContext(ctx, `SELECT `+recordCols+` FROM outputs WHERE topic = ? ORDER BY txid, vout`, topic)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		r, err := scanRecord(rows)
		if err != nil {
			return err
		}
		if err := fn(r); err != nil {
			return err
		}
	}
	return rows.Err()
}

func (s *sqliteIndex) Expired(ctx context.Context, topic string, before uint64, limit int) ([]*Record, error) {
	lim := int64(-1)
	if limit > 0 {
		lim = int64(limit)
	}
	var all []*Record
	before = min(before, math.MaxInt64)
	for _, spent := range []int{0, 1} {
		recs, err := s.query(ctx, `SELECT `+recordCols+` FROM outputs WHERE topic = ? AND spent = ? AND score < ? ORDER BY score LIMIT ?`,
			topic, spent, int64(before), lim) //nolint:gosec // clamped to int64 above
		if err != nil {
			return nil, err
		}
		all = append(all, recs...)
	}
	slices.SortStableFunc(all, func(a, b *Record) int {
		switch {
		case a.Score < b.Score:
			return -1
		case a.Score > b.Score:
			return 1
		}
		return 0
	})
	if limit > 0 && len(all) > limit {
		all = all[:limit]
	}
	return all, nil
}

func (s *sqliteIndex) Refs(ctx context.Context, txid chainhash.Hash) (rows, applied bool, err error) {
	var r, a int
	err = s.db.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM outputs WHERE txid = ?), EXISTS (SELECT 1 FROM applied_transactions WHERE txid = ?)`,
		txid[:], txid[:]).Scan(&r, &a)
	return r == 1, a == 1, err
}

func (s *sqliteIndex) Forget(ctx context.Context, topic string, txid chainhash.Hash, vouts []uint32, appliedBefore uint64, tip uint32) (Forgotten, error) {
	var f Forgotten
	s.mu.Lock()
	defer s.mu.Unlock()
	err := s.tx(ctx, func(tx *sql.Tx) error {
		var last *Record
		for _, v := range slices.Compact(slices.Sorted(slices.Values(vouts))) {
			rows, err := tx.QueryContext(ctx, `SELECT `+recordCols+` FROM outputs WHERE topic = ? AND txid = ? AND vout = ?`, topic, txid[:], v)
			if err != nil {
				return err
			}
			var r *Record
			if rows.Next() {
				r, err = scanRecord(rows)
			}
			_ = rows.Close()
			if err != nil {
				return err
			}
			if r == nil {
				continue
			}
			if _, err := tx.ExecContext(ctx, `DELETE FROM outputs WHERE topic = ? AND txid = ? AND vout = ?`, topic, txid[:], v); err != nil {
				return err
			}
			f.Rows++
			last = r
		}
		var inTopic, total int
		if err := tx.QueryRowContext(ctx, `SELECT COALESCE(SUM(CASE WHEN topic = ? THEN 1 ELSE 0 END), 0), COUNT(*) FROM outputs WHERE txid = ?`,
			topic, txid[:]).Scan(&inTopic, &total); err != nil {
			return err
		}
		if inTopic == 0 {
			res, err := tx.ExecContext(ctx, `DELETE FROM applied_transactions WHERE txid = ? AND topic = ? AND at < ?`,
				txid[:], topic, int64(min(appliedBefore, math.MaxInt64))) //nolint:gosec // clamped to int64
			if err != nil {
				return err
			}
			if n, _ := res.RowsAffected(); n > 0 {
				f.Applied = true
			}
		}
		var applied int
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM applied_transactions WHERE txid = ?`, txid[:]).Scan(&applied); err != nil {
			return err
		}
		var blob, size int64
		err := tx.QueryRowContext(ctx, `SELECT blob, blob_bytes FROM transactions WHERE txid = ?`, txid[:]).Scan(&blob, &size)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		switch {
		case total == 0 && applied == 0:
			if _, err := tx.ExecContext(ctx, `DELETE FROM transactions WHERE txid = ?`, txid[:]); err != nil {
				return err
			}
			f.Meta, f.Blob, f.BlobBytes = true, blob == 1, uint64(size) //nolint:gosec // non-negative
		case total == 0 && last != nil:
			m := &TxMeta{}
			lastRowRemoved(m, last, tip)
			if _, err := tx.ExecContext(ctx, `UPDATE transactions SET all_spent = 1, proven_height = MAX(proven_height, ?),
				deleted_height = CASE WHEN deleted_height = 0 THEN ? ELSE deleted_height END WHERE txid = ?`, m.ProvenHeight, m.DeletedHeight, txid[:]); err != nil {
				return err
			}
		}
		return nil
	})
	return f, err
}

func (s *sqliteIndex) DeleteTx(ctx context.Context, txid chainhash.Hash) (*TxMeta, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out *TxMeta
	err := s.tx(ctx, func(tx *sql.Tx) error {
		var r, a int
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM outputs WHERE txid = ?), EXISTS (SELECT 1 FROM applied_transactions WHERE txid = ?)`,
			txid[:], txid[:]).Scan(&r, &a); err != nil {
			return err
		}
		if r == 1 || a == 1 {
			return nil
		}
		m := TxMeta{Txid: txid}
		var blob, all int
		var size int64
		err := tx.QueryRowContext(ctx, `SELECT blob, blob_bytes, all_spent, proven_height, deleted_height FROM transactions WHERE txid = ?`, txid[:]).
			Scan(&blob, &size, &all, &m.ProvenHeight, &m.DeletedHeight)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		m.Blob, m.BlobBytes, m.AllSpent = blob == 1, uint64(size), all == 1 //nolint:gosec // non-negative
		if _, err := tx.ExecContext(ctx, `DELETE FROM transactions WHERE txid = ?`, txid[:]); err != nil {
			return err
		}
		out = &m
		return nil
	})
	return out, err
}

func (s *sqliteIndex) TxPage(ctx context.Context, after *chainhash.Hash, limit int) ([]TxMeta, error) {
	lim := int64(-1)
	if limit > 0 {
		lim = int64(limit)
	}
	var from []byte
	if after != nil {
		from = after[:]
	}
	rows, err := s.db.QueryContext(ctx, `SELECT txid, blob, blob_bytes, all_spent, proven_height, deleted_height FROM transactions
		WHERE ? IS NULL OR txid > ? ORDER BY txid LIMIT ?`, from, from, lim)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []TxMeta
	for rows.Next() {
		var b []byte
		var blob, all int
		var size int64
		m := TxMeta{}
		if err := rows.Scan(&b, &blob, &size, &all, &m.ProvenHeight, &m.DeletedHeight); err != nil {
			return nil, err
		}
		m.Blob, m.BlobBytes, m.AllSpent = blob == 1, uint64(size), all == 1 //nolint:gosec // non-negative
		copy(m.Txid[:], b)
		out = append(out, m)
	}
	return out, rows.Err()
}

func (s *sqliteIndex) AppliedPage(ctx context.Context, topic string, after *chainhash.Hash, limit int) ([]AppliedRecord, error) {
	lim := int64(-1)
	if limit > 0 {
		lim = int64(limit)
	}
	var from []byte
	if after != nil {
		from = after[:]
	}
	rows, err := s.db.QueryContext(ctx, `SELECT txid, at FROM applied_transactions WHERE topic = ? AND (? IS NULL OR txid > ?) ORDER BY txid LIMIT ?`,
		topic, from, from, lim)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []AppliedRecord
	for rows.Next() {
		var b []byte
		var at int64
		if err := rows.Scan(&b, &at); err != nil {
			return nil, err
		}
		var r AppliedRecord
		copy(r.Txid[:], b)
		r.At = uint64(at) //nolint:gosec // non-negative
		out = append(out, r)
	}
	return out, rows.Err()
}

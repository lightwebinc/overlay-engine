package store

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"slices"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/cockroachdb/pebble/v2"
)

// Maintenance of the Pebble index (prune.go, gc.go). Applied records keep
// the time they were written (microseconds, big-endian) as their value from
// overlay-engine v0.12.0; a record written before has an empty value.

func (p *pebbleIndex) Flush() error { return p.db.Flush() }

func (p *pebbleIndex) Rows(ctx context.Context, topic string, fn func(*Record) error) error {
	pre := append(append([]byte{'o'}, topic...), 0)
	it, err := p.db.NewIter(&pebble.IterOptions{LowerBound: pre, UpperBound: prefixEnd(pre)})
	if err != nil {
		return err
	}
	defer func() { _ = it.Close() }()
	for ok := it.First(); ok; ok = it.Next() {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		k := it.Key()[len(pre):]
		if len(k) != 36 {
			return errors.New("store: malformed o key")
		}
		r := &Record{Topic: topic}
		copy(r.Outpoint.Txid[:], k[:32])
		r.Outpoint.Index = binary.BigEndian.Uint32(k[32:])
		if err := decodeRecord(it.Value(), r); err != nil {
			return err
		}
		if err := fn(r); err != nil {
			return err
		}
	}
	return it.Error()
}

func (p *pebbleIndex) Expired(ctx context.Context, topic string, before uint64, limit int) ([]*Record, error) {
	var all []*Record
	for _, spent := range []bool{false, true} {
		recs, err := p.expired(ctx, topic, spent, before, limit)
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

func (p *pebbleIndex) expired(ctx context.Context, topic string, spent bool, before uint64, limit int) ([]*Record, error) {
	pre := kSPrefix(topic, spent)
	hi := binary.BigEndian.AppendUint64(bytes.Clone(pre), before)
	it, err := p.db.NewIter(&pebble.IterOptions{LowerBound: pre, UpperBound: hi})
	if err != nil {
		return nil, err
	}
	defer func() { _ = it.Close() }()
	var out []*Record
	for ok := it.First(); ok && (limit <= 0 || len(out) < limit); ok = it.Next() {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		k := it.Key()
		var op transaction.Outpoint
		copy(op.Txid[:], k[len(k)-36:len(k)-4])
		op.Index = binary.BigEndian.Uint32(k[len(k)-4:])
		r, err := p.get(topic, op)
		if err != nil {
			return nil, err
		}
		if r != nil {
			out = append(out, r)
		}
	}
	return out, it.Error()
}

// hasPrefix reports whether any key starts with pre.
func (p *pebbleIndex) hasPrefix(pre []byte) (bool, error) {
	it, err := p.db.NewIter(&pebble.IterOptions{LowerBound: pre, UpperBound: prefixEnd(pre)})
	if err != nil {
		return false, err
	}
	defer func() { _ = it.Close() }()
	ok := it.First()
	return ok, it.Error()
}

// appliedTopics lists the topics that hold an applied record of txid.
func (p *pebbleIndex) appliedTopics(txid chainhash.Hash) ([]string, error) {
	pre := append([]byte{'a'}, txid[:]...)
	it, err := p.db.NewIter(&pebble.IterOptions{LowerBound: pre, UpperBound: prefixEnd(pre)})
	if err != nil {
		return nil, err
	}
	defer func() { _ = it.Close() }()
	var out []string
	for ok := it.First(); ok; ok = it.Next() {
		out = append(out, string(it.Key()[33:]))
	}
	return out, it.Error()
}

func (p *pebbleIndex) Refs(_ context.Context, txid chainhash.Hash) (rows, applied bool, err error) {
	if rows, err = p.hasPrefix(kTPrefix(txid)); err != nil {
		return false, false, err
	}
	applied, err = p.hasPrefix(append([]byte{'a'}, txid[:]...))
	return rows, applied, err
}

func (p *pebbleIndex) Forget(ctx context.Context, topic string, txid chainhash.Hash, vouts []uint32, appliedBefore uint64, tip uint32) (Forgotten, error) {
	var f Forgotten
	p.mu.Lock()
	defer p.mu.Unlock()
	b := p.db.NewBatch()
	defer func() { _ = b.Close() }()
	removed := map[uint32]bool{}
	var last *Record
	for _, v := range vouts {
		if removed[v] {
			continue
		}
		old, err := p.get(topic, transaction.Outpoint{Txid: txid, Index: v})
		if err != nil {
			return f, err
		}
		if old == nil {
			continue
		}
		if err := remove(b, old); err != nil {
			return f, err
		}
		removed[v] = true
		last = old
	}
	f.Rows = len(removed)
	recs, err := p.ByTxid(ctx, txid)
	if err != nil {
		return f, err
	}
	leftInTopic, leftAny := 0, 0
	for _, r := range recs {
		if r.Topic == topic && removed[r.Outpoint.Index] {
			continue
		}
		leftAny++
		if r.Topic == topic {
			leftInTopic++
		}
	}
	topics, err := p.appliedTopics(txid)
	if err != nil {
		return f, err
	}
	appliedLeft := len(topics)
	if leftInTopic == 0 && slices.Contains(topics, topic) {
		// Applied records are written outside mu (on the admission path);
		// one removed since the listing is simply gone.
		v, closer, err := p.db.Get(kA(txid, topic))
		if errors.Is(err, pebble.ErrNotFound) {
			appliedLeft--
		} else if err != nil {
			return f, err
		}
		at := uint64(0)
		if err == nil {
			at = appliedAt(v)
			_ = closer.Close()
		}
		if err == nil && at < appliedBefore {
			if err := b.Delete(kA(txid, topic), nil); err != nil {
				return f, err
			}
			f.Applied = true
			appliedLeft--
		}
	}
	meta, err := p.Tx(ctx, txid)
	if err != nil {
		return f, err
	}
	switch {
	case meta == nil:
	case leftAny == 0 && appliedLeft == 0:
		if err := b.Delete(kX(txid), nil); err != nil {
			return f, err
		}
		if err := b.Delete(kR(txid), nil); err != nil {
			return f, err
		}
		f.Meta, f.Blob, f.BlobBytes = true, meta.Blob, meta.BlobBytes
	case leftAny == 0 && last != nil:
		lastRowRemoved(meta, last, tip)
		if err := putTx(b, *meta); err != nil {
			return f, err
		}
	}
	if b.Empty() {
		return f, nil
	}
	return f, p.commit(b)
}

func (p *pebbleIndex) DeleteTx(ctx context.Context, txid chainhash.Hash) (*TxMeta, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	rows, applied, err := p.Refs(ctx, txid)
	if err != nil || rows || applied {
		return nil, err
	}
	meta, err := p.Tx(ctx, txid)
	if err != nil || meta == nil {
		return nil, err
	}
	b := p.db.NewBatch()
	defer func() { _ = b.Close() }()
	if err := b.Delete(kX(txid), nil); err != nil {
		return nil, err
	}
	if err := b.Delete(kR(txid), nil); err != nil {
		return nil, err
	}
	return meta, p.commit(b)
}

func (p *pebbleIndex) TxPage(ctx context.Context, after *chainhash.Hash, limit int) ([]TxMeta, error) {
	lo := []byte{'x'}
	if after != nil {
		lo = append(kX(*after), 0) // the next key after it
	}
	it, err := p.db.NewIter(&pebble.IterOptions{LowerBound: lo, UpperBound: []byte{'y'}})
	if err != nil {
		return nil, err
	}
	defer func() { _ = it.Close() }()
	var out []TxMeta
	for ok := it.First(); ok && (limit <= 0 || len(out) < limit); ok = it.Next() {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		var txid chainhash.Hash
		copy(txid[:], it.Key()[1:])
		m, err := decodeTx(txid, it.Value())
		if err != nil {
			return nil, err
		}
		out = append(out, *m)
	}
	return out, it.Error()
}

func (p *pebbleIndex) AppliedPage(ctx context.Context, topic string, after *chainhash.Hash, limit int) ([]AppliedRecord, error) {
	lo := []byte{'a'}
	if after != nil {
		lo = append(kA(*after, topic), 0)
	}
	it, err := p.db.NewIter(&pebble.IterOptions{LowerBound: lo, UpperBound: []byte{'b'}})
	if err != nil {
		return nil, err
	}
	defer func() { _ = it.Close() }()
	var out []AppliedRecord
	for ok := it.First(); ok && (limit <= 0 || len(out) < limit); ok = it.Next() {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		k := it.Key()
		if len(k) != 33+len(topic) || string(k[33:]) != topic {
			continue
		}
		var r AppliedRecord
		copy(r.Txid[:], k[1:33])
		r.At = appliedAt(it.Value())
		out = append(out, r)
	}
	return out, it.Error()
}

// appliedAt reads an applied record's time; 0 for a record without one.
func appliedAt(v []byte) uint64 {
	if len(v) != 8 {
		return 0
	}
	return binary.BigEndian.Uint64(v)
}

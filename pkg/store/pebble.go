package store

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/cockroachdb/pebble/v2"
)

// pebbleIndex keys (every integer big-endian):
//
//	o topic\0 txid vout                 -> record (encoding.go)
//	s topic\0 spent score txid vout     -> ""     Scan by (topic, spent, score)
//	t txid topic\0 vout                 -> ""     ByTxid, Get without a topic
//	m topic\0 state txid vout           -> ""     ByMerkleState
//	h topic\0 height txid vout          -> ""     AtHeight (reconcile)
//	x txid                              -> blob u8, bytes u64, allSpent u8
//	r txid                              -> ""     retention candidate (allSpent && blob)
//	a txid topic                        -> u64    applied transactions: when written, microseconds ("" before v0.12.0)
//	i host\0 topic                      -> f64    GASP interaction
//	M meta                              -> network\0 genesis\0 created
type pebbleIndex struct {
	db    *pebble.DB
	wo    *pebble.WriteOptions
	dirty atomic.Bool
	stop  chan struct{}
	done  chan struct{}
	mu    sync.Mutex // serializes read-modify-write batches
	m     *storeMetrics
	once  sync.Once
}

func openPebble(dir string, cfg Config) (*pebbleIndex, error) {
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, fmt.Errorf("store: %w", err)
	}
	cacheMB := cfg.CacheMB
	if cacheMB <= 0 {
		cacheMB = 256
	}
	cache := pebble.NewCache(int64(cacheMB) << 20)
	defer cache.Unref()
	opts := &pebble.Options{
		FormatMajorVersion: pebble.FormatNewest,
		MemTableSize:       64 << 20,
		Cache:              cache,
		Logger:             quietLogger{},
	}
	db, err := pebble.Open(dir, opts)
	if err != nil {
		// A held directory lock surfaces as EAGAIN from flock.
		if errors.Is(err, syscall.EAGAIN) || strings.Contains(err.Error(), "lock") || strings.Contains(err.Error(), "temporarily unavailable") {
			return nil, fmt.Errorf("%w: %s: %v", ErrLocked, dir, err)
		}
		return nil, fmt.Errorf("store: open pebble %s: %w", dir, err)
	}
	p := &pebbleIndex{db: db, wo: pebble.Sync, stop: make(chan struct{}), done: make(chan struct{}), m: newStoreMetrics(cfg.Metrics)}
	if cfg.WALSync > 0 {
		p.wo = pebble.NoSync
		go p.syncLoop(cfg.WALSync)
	} else {
		close(p.done)
	}
	return p, nil
}

// quietLogger drops Pebble's informational chatter; errors and fatals go to
// stderr as the default logger would send them.
type quietLogger struct{}

func (quietLogger) Infof(string, ...any) {}
func (quietLogger) Errorf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "pebble: "+format+"\n", args...)
}
func (quietLogger) Fatalf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "pebble: "+format+"\n", args...)
	os.Exit(1)
}

// syncLoop syncs the WAL every d while there were NoSync commits.
func (p *pebbleIndex) syncLoop(d time.Duration) {
	defer close(p.done)
	t := time.NewTicker(d)
	defer t.Stop()
	for {
		select {
		case <-p.stop:
			return
		case <-t.C:
			if p.dirty.Swap(false) {
				if err := p.Sync(); err != nil {
					fmt.Fprintf(os.Stderr, "store: wal sync: %v\n", err)
				}
			}
		}
	}
}

// Sync forces the WAL to disk: an empty log record committed with Sync waits
// for everything before it in the log.
func (p *pebbleIndex) Sync() error {
	start := time.Now()
	b := p.db.NewBatch()
	defer func() { _ = b.Close() }()
	if err := b.LogData(nil, nil); err != nil {
		return err
	}
	if err := b.Commit(pebble.Sync); err != nil {
		return err
	}
	p.m.walSync(time.Since(start))
	return nil
}

func (p *pebbleIndex) commit(b *pebble.Batch) error {
	if err := b.Commit(p.wo); err != nil {
		return err
	}
	if p.wo == pebble.NoSync {
		p.dirty.Store(true)
	}
	return nil
}

func (p *pebbleIndex) Close() (err error) {
	p.once.Do(func() {
		close(p.stop)
		<-p.done
		if p.dirty.Load() {
			_ = p.Sync()
		}
		err = p.db.Close()
	})
	return err
}

// Keys.

func kO(topic string, op transaction.Outpoint) []byte {
	k := make([]byte, 0, 2+len(topic)+36)
	k = append(k, 'o')
	k = append(k, topic...)
	k = append(k, 0)
	k = append(k, op.Txid[:]...)
	return binary.BigEndian.AppendUint32(k, op.Index)
}

func kS(topic string, spent bool, score uint64, op transaction.Outpoint) []byte {
	k := make([]byte, 0, 3+len(topic)+8+36)
	k = append(k, 's')
	k = append(k, topic...)
	k = append(k, 0, boolByte(spent))
	k = binary.BigEndian.AppendUint64(k, score)
	k = append(k, op.Txid[:]...)
	return binary.BigEndian.AppendUint32(k, op.Index)
}

func kSPrefix(topic string, spent bool) []byte {
	k := make([]byte, 0, 3+len(topic))
	k = append(k, 's')
	k = append(k, topic...)
	return append(k, 0, boolByte(spent))
}

func kT(txid chainhash.Hash, topic string, vout uint32) []byte {
	k := make([]byte, 0, 2+32+len(topic)+4)
	k = append(k, 't')
	k = append(k, txid[:]...)
	k = append(k, topic...)
	k = append(k, 0)
	return binary.BigEndian.AppendUint32(k, vout)
}

func kTPrefix(txid chainhash.Hash) []byte {
	k := make([]byte, 0, 33)
	k = append(k, 't')
	return append(k, txid[:]...)
}

func kM(topic string, state uint8, op transaction.Outpoint) []byte {
	k := make([]byte, 0, 3+len(topic)+36)
	k = append(k, 'm')
	k = append(k, topic...)
	k = append(k, 0, state)
	k = append(k, op.Txid[:]...)
	return binary.BigEndian.AppendUint32(k, op.Index)
}

func kH(topic string, height uint32, op transaction.Outpoint) []byte {
	k := make([]byte, 0, 2+len(topic)+4+36)
	k = append(k, 'h')
	k = append(k, topic...)
	k = append(k, 0)
	k = binary.BigEndian.AppendUint32(k, height)
	k = append(k, op.Txid[:]...)
	return binary.BigEndian.AppendUint32(k, op.Index)
}

func kX(txid chainhash.Hash) []byte { return append([]byte{'x'}, txid[:]...) }
func kR(txid chainhash.Hash) []byte { return append([]byte{'r'}, txid[:]...) }

func kA(txid chainhash.Hash, topic string) []byte {
	k := make([]byte, 0, 33+len(topic))
	k = append(k, 'a')
	k = append(k, txid[:]...)
	return append(k, topic...)
}

// kD is a readmission record (torn.go): txid, topic -> vouts.
func kD(txid chainhash.Hash, topic string) []byte {
	k := make([]byte, 0, 33+len(topic))
	k = append(k, 'd')
	k = append(k, txid[:]...)
	return append(k, topic...)
}

func (p *pebbleIndex) PutReadmit(_ context.Context, txid chainhash.Hash, topic string, vouts []uint32) error {
	v := make([]byte, 0, 4*len(vouts))
	for _, o := range vouts {
		v = binary.BigEndian.AppendUint32(v, o)
	}
	b := p.db.NewBatch()
	defer func() { _ = b.Close() }()
	if err := b.Set(kD(txid, topic), v, nil); err != nil {
		return err
	}
	return p.commit(b)
}

func (p *pebbleIndex) DeleteReadmit(_ context.Context, txid chainhash.Hash, topic string) error {
	b := p.db.NewBatch()
	defer func() { _ = b.Close() }()
	if err := b.Delete(kD(txid, topic), nil); err != nil {
		return err
	}
	return p.commit(b)
}

func (p *pebbleIndex) Readmits(ctx context.Context, fn func(txid chainhash.Hash, topic string, vouts []uint32) error) error {
	it, err := p.db.NewIter(&pebble.IterOptions{LowerBound: []byte{'d'}, UpperBound: []byte{'e'}})
	if err != nil {
		return err
	}
	defer func() { _ = it.Close() }()
	for ok := it.First(); ok; ok = it.Next() {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		k, v := it.Key(), it.Value()
		if len(k) < 33 || len(v)%4 != 0 {
			return errors.New("store: malformed readmission record")
		}
		var txid chainhash.Hash
		copy(txid[:], k[1:33])
		vouts := make([]uint32, 0, len(v)/4)
		for i := 0; i < len(v); i += 4 {
			vouts = append(vouts, binary.BigEndian.Uint32(v[i:]))
		}
		if err := fn(txid, string(k[33:]), vouts); err != nil {
			return err
		}
	}
	return it.Error()
}

func kI(host, topic string) []byte {
	k := make([]byte, 0, 2+len(host)+len(topic))
	k = append(k, 'i')
	k = append(k, host...)
	k = append(k, 0)
	return append(k, topic...)
}

var (
	kMeta = []byte("Mmeta")
	kTip  = []byte("Mtip")
)

func boolByte(b bool) byte {
	if b {
		return 1
	}
	return 0
}

// prefixEnd is the smallest key greater than every key with prefix p.
func prefixEnd(p []byte) []byte {
	e := bytes.Clone(p)
	for i := len(e) - 1; i >= 0; i-- {
		if e[i] != 0xff {
			e[i]++
			return e[:i+1]
		}
	}
	return nil // every byte 0xff: no upper bound
}

// secondaries are the index keys derived from a record.
func secondaries(r *Record) [][]byte {
	return [][]byte{
		kS(r.Topic, r.Spent, r.Score, r.Outpoint),
		kT(r.Outpoint.Txid, r.Topic, r.Outpoint.Index),
		kM(r.Topic, r.MerkleState, r.Outpoint),
		kH(r.Topic, r.BlockHeight, r.Outpoint),
	}
}

// write puts a record and its secondaries, removing old's stale secondaries.
func write(b *pebble.Batch, old, r *Record) error {
	if old != nil {
		for _, k := range secondaries(old) {
			if err := b.Delete(k, nil); err != nil {
				return err
			}
		}
	}
	if err := b.Set(kO(r.Topic, r.Outpoint), encodeRecord(r), nil); err != nil {
		return err
	}
	for _, k := range secondaries(r) {
		if err := b.Set(k, nil, nil); err != nil {
			return err
		}
	}
	return nil
}

func remove(b *pebble.Batch, r *Record) error {
	if err := b.Delete(kO(r.Topic, r.Outpoint), nil); err != nil {
		return err
	}
	for _, k := range secondaries(r) {
		if err := b.Delete(k, nil); err != nil {
			return err
		}
	}
	return nil
}

// get reads one record; nil when absent.
func (p *pebbleIndex) get(topic string, op transaction.Outpoint) (*Record, error) {
	v, closer, err := p.db.Get(kO(topic, op))
	if errors.Is(err, pebble.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer func() { _ = closer.Close() }()
	r := &Record{Topic: topic, Outpoint: op}
	if err := decodeRecord(v, r); err != nil {
		return nil, err
	}
	return r, nil
}

// Meta.

func (p *pebbleIndex) Meta(context.Context) (*Meta, error) {
	v, closer, err := p.db.Get(kMeta)
	if errors.Is(err, pebble.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer func() { _ = closer.Close() }()
	parts := strings.SplitN(string(v), "\x00", 3)
	if len(parts) != 3 {
		return nil, errors.New("store: malformed meta record")
	}
	return &Meta{Network: parts[0], Genesis: parts[1], Created: parts[2]}, nil
}

func (p *pebbleIndex) SetMeta(_ context.Context, m Meta) error {
	return p.db.Set(kMeta, []byte(m.Network+"\x00"+m.Genesis+"\x00"+m.Created), pebble.Sync)
}

// Reads.

func (p *pebbleIndex) Get(_ context.Context, op transaction.Outpoint, topic *string) ([]*Record, error) {
	if topic != nil {
		r, err := p.get(*topic, op)
		if err != nil || r == nil {
			return nil, err
		}
		return []*Record{r}, nil
	}
	recs, err := p.ByTxid(context.Background(), op.Txid)
	if err != nil {
		return nil, err
	}
	out := recs[:0]
	for _, r := range recs {
		if r.Outpoint.Index == op.Index {
			out = append(out, r)
		}
	}
	return out, nil
}

func (p *pebbleIndex) ByTxid(_ context.Context, txid chainhash.Hash) ([]*Record, error) {
	pre := kTPrefix(txid)
	it, err := p.db.NewIter(&pebble.IterOptions{LowerBound: pre, UpperBound: prefixEnd(pre)})
	if err != nil {
		return nil, err
	}
	defer func() { _ = it.Close() }()
	var out []*Record
	for ok := it.First(); ok; ok = it.Next() {
		rest := it.Key()[33:]
		z := bytes.IndexByte(rest, 0)
		if z < 0 || len(rest) != z+5 {
			return nil, errors.New("store: malformed t key")
		}
		r, err := p.get(string(rest[:z]), transaction.Outpoint{Txid: txid, Index: binary.BigEndian.Uint32(rest[z+1:])})
		if err != nil {
			return nil, err
		}
		if r == nil {
			return nil, fmt.Errorf("store: index key without a row: %s.%d in %s", txid.String(), binary.BigEndian.Uint32(rest[z+1:]), rest[:z])
		}
		out = append(out, r)
	}
	return out, it.Error()
}

func (p *pebbleIndex) Scan(_ context.Context, topic string, since uint64, limit uint32, spent *bool) ([]*Record, error) {
	if spent == nil {
		pre := append(append([]byte{'o'}, topic...), 0)
		it, err := p.db.NewIter(&pebble.IterOptions{LowerBound: pre, UpperBound: prefixEnd(pre)})
		if err != nil {
			return nil, err
		}
		defer func() { _ = it.Close() }()
		var out []*Record
		for ok := it.First(); ok && (limit == 0 || uint32(len(out)) < limit); ok = it.Next() {
			k := it.Key()[len(pre):]
			if len(k) != 36 {
				return nil, errors.New("store: malformed o key")
			}
			r := &Record{Topic: topic}
			copy(r.Outpoint.Txid[:], k[:32])
			r.Outpoint.Index = binary.BigEndian.Uint32(k[32:])
			if err := decodeRecord(it.Value(), r); err != nil {
				return nil, err
			}
			out = append(out, r)
		}
		return out, it.Error()
	}
	pre := kSPrefix(topic, *spent)
	lo := binary.BigEndian.AppendUint64(bytes.Clone(pre), since)
	it, err := p.db.NewIter(&pebble.IterOptions{LowerBound: lo, UpperBound: prefixEnd(pre)})
	if err != nil {
		return nil, err
	}
	defer func() { _ = it.Close() }()
	var out []*Record
	for ok := it.First(); ok && (limit == 0 || uint32(len(out)) < limit); ok = it.Next() {
		k := it.Key()
		var op transaction.Outpoint
		copy(op.Txid[:], k[len(k)-36:len(k)-4])
		op.Index = binary.BigEndian.Uint32(k[len(k)-4:])
		r, err := p.get(topic, op)
		if err != nil {
			return nil, err
		}
		if r == nil {
			return nil, fmt.Errorf("store: index key without a row: %s in %s", op.String(), topic)
		}
		out = append(out, r)
	}
	return out, it.Error()
}

func (p *pebbleIndex) ByMerkleState(_ context.Context, topic string, state uint8, limit uint32) ([]transaction.Outpoint, error) {
	pre := append(append([]byte{'m'}, topic...), 0, state)
	it, err := p.db.NewIter(&pebble.IterOptions{LowerBound: pre, UpperBound: prefixEnd(pre)})
	if err != nil {
		return nil, err
	}
	defer func() { _ = it.Close() }()
	var out []transaction.Outpoint
	for ok := it.First(); ok && (limit == 0 || uint32(len(out)) < limit); ok = it.Next() {
		k := it.Key()
		var op transaction.Outpoint
		copy(op.Txid[:], k[len(k)-36:len(k)-4])
		op.Index = binary.BigEndian.Uint32(k[len(k)-4:])
		out = append(out, op)
	}
	return out, it.Error()
}

func (p *pebbleIndex) AtHeight(_ context.Context, topic string, height uint32) ([]*Record, error) {
	pre := binary.BigEndian.AppendUint32(append(append([]byte{'h'}, topic...), 0), height)
	it, err := p.db.NewIter(&pebble.IterOptions{LowerBound: pre, UpperBound: prefixEnd(pre)})
	if err != nil {
		return nil, err
	}
	defer func() { _ = it.Close() }()
	var out []*Record
	for ok := it.First(); ok; ok = it.Next() {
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

// Writes. Read-modify-write batches hold mu so two writers cannot both read
// the same old row and lose one another's secondary-key deletes.

func (p *pebbleIndex) Insert(_ context.Context, recs []*Record, tx *TxMeta) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	b := p.db.NewBatch()
	defer func() { _ = b.Close() }()
	for _, r := range recs {
		if err := validTopic(r.Topic); err != nil {
			return err
		}
		old, err := p.get(r.Topic, r.Outpoint)
		if err != nil {
			return err
		}
		if old != nil {
			continue
		}
		if err := write(b, nil, r); err != nil {
			return err
		}
	}
	if tx != nil {
		cur, err := p.Tx(context.Background(), tx.Txid)
		if err != nil {
			return err
		}
		meta := *tx
		if cur != nil {
			meta.AllSpent = cur.AllSpent
			if !tx.Blob {
				meta.Blob, meta.BlobBytes = cur.Blob, cur.BlobBytes
			}
		}
		if len(recs) > 0 {
			meta.AllSpent = false // a fresh unspent row
		}
		if err := putTx(b, meta); err != nil {
			return err
		}
	}
	return p.commit(b)
}

func encodeTx(m TxMeta) []byte {
	v := make([]byte, 0, 18)
	v = append(v, boolByte(m.Blob))
	v = binary.BigEndian.AppendUint64(v, m.BlobBytes)
	v = append(v, boolByte(m.AllSpent))
	v = binary.BigEndian.AppendUint32(v, m.ProvenHeight)
	return binary.BigEndian.AppendUint32(v, m.DeletedHeight)
}

func decodeTx(txid chainhash.Hash, v []byte) (*TxMeta, error) {
	if len(v) < 18 {
		return nil, errors.New("store: short tx meta")
	}
	return &TxMeta{Txid: txid, Blob: v[0] == 1, BlobBytes: binary.BigEndian.Uint64(v[1:]), AllSpent: v[9] == 1,
		ProvenHeight: binary.BigEndian.Uint32(v[10:]), DeletedHeight: binary.BigEndian.Uint32(v[14:])}, nil
}

func putTx(b *pebble.Batch, m TxMeta) error {
	if err := b.Set(kX(m.Txid), encodeTx(m), nil); err != nil {
		return err
	}
	if m.Blob && m.AllSpent {
		return b.Set(kR(m.Txid), nil, nil)
	}
	return b.Delete(kR(m.Txid), nil)
}

func (p *pebbleIndex) Tx(_ context.Context, txid chainhash.Hash) (*TxMeta, error) {
	v, closer, err := p.db.Get(kX(txid))
	if errors.Is(err, pebble.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer func() { _ = closer.Close() }()
	return decodeTx(txid, v)
}

func (p *pebbleIndex) SetTxBlob(_ context.Context, txid chainhash.Hash, present bool, size uint64) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	cur, err := p.Tx(context.Background(), txid)
	if err != nil {
		return err
	}
	m := TxMeta{Txid: txid}
	if cur != nil {
		m = *cur
	}
	m.Blob, m.BlobBytes = present, size
	if !present {
		m.BlobBytes = 0
	}
	b := p.db.NewBatch()
	defer func() { _ = b.Close() }()
	if err := putTx(b, m); err != nil {
		return err
	}
	return p.commit(b)
}

func (p *pebbleIndex) Delete(ctx context.Context, topic string, op transaction.Outpoint, tip uint32) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	old, err := p.get(topic, op)
	if err != nil || old == nil {
		return err
	}
	b := p.db.NewBatch()
	defer func() { _ = b.Close() }()
	if err := remove(b, old); err != nil {
		return err
	}
	recs, err := p.ByTxid(ctx, op.Txid)
	if err != nil {
		return err
	}
	if len(recs) == 1 { // the one being removed
		cur, err := p.Tx(ctx, op.Txid)
		if err != nil {
			return err
		}
		if cur != nil {
			lastRowRemoved(cur, old, tip)
			if err := putTx(b, *cur); err != nil {
				return err
			}
		}
	}
	return p.commit(b)
}

func (p *pebbleIndex) MarkSpent(_ context.Context, topic string, ops []transaction.Outpoint, spendTxid chainhash.Hash) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	b := p.db.NewBatch()
	defer func() { _ = b.Close() }()
	spentNow := map[transaction.Outpoint]bool{}
	txids := map[chainhash.Hash]bool{}
	for _, op := range ops {
		old, err := p.get(topic, op)
		if err != nil {
			return err
		}
		if old == nil || old.Spent {
			continue
		}
		r := *old
		r.Spent, r.SpendTxid = true, &spendTxid
		if err := write(b, old, &r); err != nil {
			return err
		}
		spentNow[op] = true
		txids[op.Txid] = true
	}
	// A transaction whose rows are now all spent (across every topic) is a
	// retention candidate.
	for txid := range txids {
		recs, err := p.ByTxid(context.Background(), txid)
		if err != nil {
			return err
		}
		all := true
		for _, r := range recs {
			if !r.Spent && !spentNow[r.Outpoint] {
				all = false
				break
			}
		}
		if !all {
			continue
		}
		cur, err := p.Tx(context.Background(), txid)
		if err != nil {
			return err
		}
		if cur == nil {
			continue
		}
		cur.AllSpent = true
		if err := putTx(b, *cur); err != nil {
			return err
		}
	}
	return p.commit(b)
}

// rewrite applies fn to one row under the lock.
func (p *pebbleIndex) rewrite(topic string, op transaction.Outpoint, fn func(r *Record)) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	old, err := p.get(topic, op)
	if err != nil || old == nil {
		return err
	}
	r := *old
	fn(&r)
	b := p.db.NewBatch()
	defer func() { _ = b.Close() }()
	if err := write(b, old, &r); err != nil {
		return err
	}
	return p.commit(b)
}

func (p *pebbleIndex) SetConsumedBy(_ context.Context, topic string, op transaction.Outpoint, consumedBy []transaction.Outpoint) error {
	return p.rewrite(topic, op, func(r *Record) { r.ConsumedBy = consumedBy })
}

func (p *pebbleIndex) SetBlock(_ context.Context, topic string, op transaction.Outpoint, height uint32, idx uint64) error {
	return p.rewrite(topic, op, func(r *Record) { r.BlockHeight, r.BlockIdx = height, idx })
}

func (p *pebbleIndex) SetMerkleRoot(_ context.Context, txid chainhash.Hash, root *chainhash.Hash, height uint32, idx uint64) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	recs, err := p.ByTxid(context.Background(), txid)
	if err != nil {
		return err
	}
	b := p.db.NewBatch()
	defer func() { _ = b.Close() }()
	for _, old := range recs {
		r := *old
		r.MerkleRoot = root
		if root != nil {
			r.BlockHeight, r.BlockIdx = height, idx
		}
		if err := write(b, old, &r); err != nil {
			return err
		}
	}
	return p.commit(b)
}

func (p *pebbleIndex) SetMerkleStates(_ context.Context, updates []StateUpdate) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	b := p.db.NewBatch()
	defer func() { _ = b.Close() }()
	for _, u := range updates {
		old, err := p.get(u.Topic, u.Outpoint)
		if err != nil {
			return err
		}
		if old == nil || old.MerkleState == u.State {
			continue
		}
		r := *old
		r.MerkleState = u.State
		if err := write(b, old, &r); err != nil {
			return err
		}
	}
	return p.commit(b)
}

func (p *pebbleIndex) PutApplied(_ context.Context, txid chainhash.Hash, topic string) error {
	if err := validTopic(topic); err != nil {
		return err
	}
	b := p.db.NewBatch()
	defer func() { _ = b.Close() }()
	if err := b.Set(kA(txid, topic), binary.BigEndian.AppendUint64(nil, nowMicros()), nil); err != nil {
		return err
	}
	return p.commit(b)
}

func (p *pebbleIndex) DeleteApplied(_ context.Context, txid chainhash.Hash, topic string) error {
	b := p.db.NewBatch()
	defer func() { _ = b.Close() }()
	if err := b.Delete(kA(txid, topic), nil); err != nil {
		return err
	}
	return p.commit(b)
}

func (p *pebbleIndex) Applied(ctx context.Context, topic string) ([]chainhash.Hash, error) {
	it, err := p.db.NewIter(&pebble.IterOptions{LowerBound: []byte{'a'}, UpperBound: []byte{'b'}})
	if err != nil {
		return nil, err
	}
	defer func() { _ = it.Close() }()
	var out []chainhash.Hash
	for ok := it.First(); ok; ok = it.Next() {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		k := it.Key()
		if len(k) != 33+len(topic) || string(k[33:]) != topic {
			continue
		}
		var txid chainhash.Hash
		copy(txid[:], k[1:33])
		out = append(out, txid)
	}
	return out, it.Error()
}

func (p *pebbleIndex) HasApplied(_ context.Context, txid chainhash.Hash, topic string) (bool, error) {
	_, closer, err := p.db.Get(kA(txid, topic))
	if errors.Is(err, pebble.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	_ = closer.Close()
	return true, nil
}

func (p *pebbleIndex) SetInteraction(_ context.Context, host, topic string, since float64) error {
	b := p.db.NewBatch()
	defer func() { _ = b.Close() }()
	if err := b.Set(kI(host, topic), binary.BigEndian.AppendUint64(nil, math.Float64bits(since)), nil); err != nil {
		return err
	}
	return p.commit(b)
}

func (p *pebbleIndex) Interaction(_ context.Context, host, topic string) (float64, error) {
	v, closer, err := p.db.Get(kI(host, topic))
	if errors.Is(err, pebble.ErrNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	defer func() { _ = closer.Close() }()
	if len(v) != 8 {
		return 0, errors.New("store: malformed interaction")
	}
	return math.Float64frombits(binary.BigEndian.Uint64(v)), nil
}

// Retention and maintenance.

func (p *pebbleIndex) RetentionCandidates(ctx context.Context, maxHeight uint32, limit int) ([]chainhash.Hash, error) {
	it, err := p.db.NewIter(&pebble.IterOptions{LowerBound: []byte{'r'}, UpperBound: []byte{'s'}})
	if err != nil {
		return nil, err
	}
	defer func() { _ = it.Close() }()
	var out []chainhash.Hash
	for ok := it.First(); ok && (limit <= 0 || len(out) < limit); ok = it.Next() {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		var txid chainhash.Hash
		copy(txid[:], it.Key()[1:])
		recs, err := p.ByTxid(ctx, txid)
		if err != nil {
			return nil, err
		}
		meta, err := p.Tx(ctx, txid)
		if err != nil {
			return nil, err
		}
		if meta != nil && eligible(meta, recs, maxHeight) {
			out = append(out, txid)
		}
	}
	return out, it.Error()
}

func (p *pebbleIndex) Tip(context.Context) (uint32, error) {
	v, closer, err := p.db.Get(kTip)
	if errors.Is(err, pebble.ErrNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	defer func() { _ = closer.Close() }()
	if len(v) != 4 {
		return 0, errors.New("store: malformed tip")
	}
	return binary.BigEndian.Uint32(v), nil
}

func (p *pebbleIndex) SetTip(ctx context.Context, height uint32) error {
	cur, err := p.Tip(ctx)
	if err != nil || height <= cur {
		return err
	}
	b := p.db.NewBatch()
	defer func() { _ = b.Close() }()
	if err := b.Set(kTip, binary.BigEndian.AppendUint32(nil, height), nil); err != nil {
		return err
	}
	return p.commit(b)
}

func (p *pebbleIndex) Txs(ctx context.Context, fn func(TxMeta) error) error {
	it, err := p.db.NewIter(&pebble.IterOptions{LowerBound: []byte{'x'}, UpperBound: []byte{'y'}})
	if err != nil {
		return err
	}
	defer func() { _ = it.Close() }()
	for ok := it.First(); ok; ok = it.Next() {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var txid chainhash.Hash
		copy(txid[:], it.Key()[1:])
		m, err := decodeTx(txid, it.Value())
		if err != nil {
			return err
		}
		if err := fn(*m); err != nil {
			return err
		}
	}
	return it.Error()
}

func (p *pebbleIndex) Topics(context.Context) ([]string, error) {
	it, err := p.db.NewIter(&pebble.IterOptions{LowerBound: []byte{'o'}, UpperBound: []byte{'p'}})
	if err != nil {
		return nil, err
	}
	defer func() { _ = it.Close() }()
	var out []string
	for ok := it.First(); ok; {
		k := it.Key()
		z := bytes.IndexByte(k[1:], 0)
		if z < 0 {
			return nil, errors.New("store: malformed o key")
		}
		topic := string(k[1 : 1+z])
		out = append(out, topic)
		ok = it.SeekGE(prefixEnd(append(append([]byte{'o'}, topic...), 0)))
	}
	return out, it.Error()
}

func (p *pebbleIndex) Stats(ctx context.Context) (Stats, error) {
	st := Stats{Backend: "pebble", Topics: map[string]TopicStats{}}
	topics, err := p.Topics(ctx)
	if err != nil {
		return st, err
	}
	for _, t := range topics {
		var ts TopicStats
		recs, err := p.Scan(ctx, t, 0, 0, nil)
		if err != nil {
			return st, err
		}
		for _, r := range recs {
			ts.Outputs++
			if !r.Spent {
				ts.Unspent++
			}
		}
		st.Topics[t] = ts
	}
	if err := p.Txs(ctx, func(m TxMeta) error {
		st.Transactions++
		if m.Blob {
			st.WithBlob++
			st.BlobBytes += m.BlobBytes
			if m.AllSpent {
				st.Candidates++
			}
		}
		return nil
	}); err != nil {
		return st, err
	}
	n, err := p.count([]byte{'a'}, []byte{'b'})
	st.Applied = n
	return st, err
}

func (p *pebbleIndex) count(lo, hi []byte) (uint64, error) {
	it, err := p.db.NewIter(&pebble.IterOptions{LowerBound: lo, UpperBound: hi})
	if err != nil {
		return 0, err
	}
	defer func() { _ = it.Close() }()
	var n uint64
	for ok := it.First(); ok; ok = it.Next() {
		n++
	}
	return n, it.Error()
}

func (p *pebbleIndex) Checkpoint(_ context.Context, dir string) error {
	if err := ensureAbsent(dir); err != nil {
		return err
	}
	return p.db.Checkpoint(dir, pebble.WithFlushedWAL())
}

// nowMicros is the time an applied record is written, microseconds.
func nowMicros() uint64 { return uint64(time.Now().UnixMicro()) } //nolint:gosec // after 1970

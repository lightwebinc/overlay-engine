package store

import (
	"context"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
)

// store gc: what no row refers to any more. It runs ONLINE, in batches,
// against a serving engine (POST /admin/gc) or a stopped one's store (the
// CLI), and reads before it removes:
//
//	dropped       a transaction no row and no applied record of any topic
//	              refers to (its rows dropped with drop-topic, removed by a
//	              module, or pruned): its meta and its blob go
//	rowless       a transaction no row refers to but an applied record
//	              still names (the engine removed its spent rows; or no
//	              topic admitted an output of it): counted, and with
//	              -rowless its blob goes (the applied records and the meta,
//	              marked blobless, stay: a duplicate is still answered as
//	              one); otherwise block retention's (OVERLAY_STORE_RETENTION_BLOCKS)
//	unreferenced  a blob file no meta claims (a write whose index batch was
//	              lost, a meta gc removed before its file)
//	meta          a blobless meta nothing refers to (retention took the blob)
//	temp          a temporary file a dead write left, older than an hour
//
// A transaction a held row names as ancillary keeps its blob (protected).
//
// Safe beside admissions and catch-up (both write through InsertOutputs):
// each removal is decided again under the transaction's stripe, which an
// admission holds from its blob to its rows (locks.go), in an index batch
// that checks what still refers to it; the index is synced before the
// batch's files go, and each file is checked again under its stripe. Beside
// a checkpoint: no blob goes while one runs (fence). Between batches it
// rests as long as the batch took.

// GCOptions configure one run.
type GCOptions struct {
	// DryRun counts and removes nothing.
	DryRun bool
	// Rowless also removes the blobs of the rowless class.
	Rowless bool
	// Batch is transactions or files per batch; 0 is 512.
	Batch int
	// TempAge is how old a temporary file must be; 0 is an hour.
	TempAge time.Duration
}

// GCClass is one class of a run: found (dry: what would go) and removed.
type GCClass struct {
	Found        uint64 `json:"found"`
	Bytes        uint64 `json:"bytes"`
	Removed      uint64 `json:"removed"`
	RemovedBytes uint64 `json:"removed_bytes"`
}

// GCResult is what one run found and did.
type GCResult struct {
	DryRun  bool `json:"dry_run"`
	Rowless bool `json:"with_rowless"`
	// Transactions and Files are the metas and the blob files read.
	Transactions uint64  `json:"transactions"`
	Files        uint64  `json:"files"`
	Dropped      GCClass `json:"dropped"`
	RowlessTxs   GCClass `json:"rowless"`
	Unreferenced GCClass `json:"unreferenced"`
	Metas        GCClass `json:"meta"`
	Temp         GCClass `json:"temp"`
	// Protected are rowless transactions a held row names as ancillary:
	// kept.
	Protected GCClass `json:"protected"`
	TookMS    float64 `json:"took_ms"`
}

func (r *GCResult) classes() map[string]*GCClass {
	return map[string]*GCClass{"dropped": &r.Dropped, "rowless": &r.RowlessTxs, "unreferenced": &r.Unreferenced,
		"meta": &r.Metas, "temp": &r.Temp}
}

// GC runs once, after any maintenance pass (retention, prune, gc) running.
func (s *Store) GC(ctx context.Context, o GCOptions) (GCResult, error) {
	s.maint.Lock()
	defer s.maint.Unlock()
	return s.gcRun(ctx, o)
}

// TryGC is GC unless a maintenance pass is running, when it answers ok
// false at once.
func (s *Store) TryGC(ctx context.Context, o GCOptions) (res GCResult, ok bool, err error) {
	if !s.maint.TryLock() {
		return res, false, nil
	}
	defer s.maint.Unlock()
	res, err = s.gcRun(ctx, o)
	return res, true, err
}

func (s *Store) gcRun(ctx context.Context, o GCOptions) (GCResult, error) {
	start := time.Now()
	res := GCResult{DryRun: o.DryRun, Rowless: o.Rowless}
	err := s.gc(ctx, o, &res)
	res.TookMS = ms(time.Since(start))
	result := "ok"
	if err != nil {
		result = "error"
	}
	s.m.gc(result, &res)
	return res, err
}

type gcItem struct {
	txid  chainhash.Hash
	bytes uint64
	class *GCClass
}

func (s *Store) gc(ctx context.Context, o GCOptions, res *GCResult) error {
	batch := o.Batch
	if batch <= 0 {
		batch = 512
	}
	age := o.TempAge
	if age <= 0 {
		age = time.Hour
	}
	// Ancillary transactions of held rows keep their blobs.
	protected := map[chainhash.Hash]bool{}
	topics, err := s.Index.Topics(ctx)
	if err != nil {
		return err
	}
	for _, t := range topics {
		if err := s.Index.Rows(ctx, t, func(r *Record) error {
			for _, a := range r.AncillaryTxids {
				protected[a] = true
			}
			return nil
		}); err != nil {
			return err
		}
	}

	// Metas.
	var after *chainhash.Hash
	for {
		page, err := s.Index.TxPage(ctx, after, batch)
		if err != nil {
			return err
		}
		if len(page) == 0 {
			break
		}
		after = &page[len(page)-1].Txid
		t0 := time.Now()
		var drop, rowless []gcItem
		for _, m := range page {
			res.Transactions++
			rows, applied, err := s.Index.Refs(ctx, m.Txid)
			if err != nil {
				return err
			}
			switch {
			case rows:
			case protected[m.Txid]:
				if m.Blob {
					res.Protected.Found++
					res.Protected.Bytes += m.BlobBytes
				}
			case !applied && m.Blob:
				res.Dropped.Found++
				res.Dropped.Bytes += m.BlobBytes
				drop = append(drop, gcItem{m.Txid, m.BlobBytes, &res.Dropped})
			case !applied:
				res.Metas.Found++
				drop = append(drop, gcItem{m.Txid, 0, &res.Metas})
			case m.Blob:
				res.RowlessTxs.Found++
				res.RowlessTxs.Bytes += m.BlobBytes
				if o.Rowless {
					rowless = append(rowless, gcItem{m.Txid, m.BlobBytes, &res.RowlessTxs})
				}
			}
		}
		if !o.DryRun && len(drop)+len(rowless) > 0 {
			if err := s.gcMetas(ctx, drop, rowless); err != nil {
				return err
			}
			if err := rest(ctx, time.Since(t0)); err != nil {
				return err
			}
		}
		if len(page) < batch {
			break
		}
	}

	// Blob files no meta claims.
	var files []gcItem
	flush := func() error {
		if o.DryRun || len(files) == 0 {
			files = files[:0]
			return nil
		}
		t0 := time.Now()
		err := s.gcFiles(ctx, files)
		files = files[:0]
		if err != nil {
			return err
		}
		return rest(ctx, time.Since(t0))
	}
	if err := s.Blobs.Walk(ctx, func(txid chainhash.Hash, size int64) error {
		res.Files++
		m, err := s.Index.Tx(ctx, txid)
		if err != nil {
			return err
		}
		if m != nil && m.Blob {
			return nil
		}
		if protected[txid] {
			res.Protected.Found++
			res.Protected.Bytes += uint64(size) //nolint:gosec // a size
			return nil
		}
		res.Unreferenced.Found++
		res.Unreferenced.Bytes += uint64(size)                               //nolint:gosec // a size
		files = append(files, gcItem{txid, uint64(size), &res.Unreferenced}) //nolint:gosec // a size
		if len(files) >= batch {
			return flush()
		}
		return nil
	}); err != nil {
		return err
	}
	if err := flush(); err != nil {
		return err
	}

	// Temporary files a dead write left.
	return s.Blobs.Temp(ctx, age, o.DryRun, func(_ string, size int64) {
		res.Temp.Found++
		res.Temp.Bytes += uint64(size) //nolint:gosec // a size
		if !o.DryRun {
			res.Temp.Removed++
			res.Temp.RemovedBytes += uint64(size) //nolint:gosec // a size
		}
	})
}

// gcMetas removes one batch: the metas nothing refers to and (rowless) the
// blob claims of transactions no row refers to, each decided again in the
// index under its stripe; then, the index synced, their blobs.
func (s *Store) gcMetas(ctx context.Context, drop, rowless []gcItem) error {
	s.lk.fence.RLock()
	defer s.lk.fence.RUnlock()
	var files []gcItem
	for _, it := range drop {
		stripe := s.lk.stripe(it.txid)
		stripe.Lock()
		var m *TxMeta
		err := s.lk.writing(func() (err error) {
			m, err = s.Index.DeleteTx(ctx, it.txid)
			return err
		})
		stripe.Unlock()
		if err != nil {
			return err
		}
		switch {
		case m == nil:
		case m.Blob:
			files = append(files, gcItem{it.txid, m.BlobBytes, it.class})
		default:
			it.class.Removed++
		}
	}
	for _, it := range rowless {
		stripe := s.lk.stripe(it.txid)
		stripe.Lock()
		marked := false
		err := s.lk.writing(func() error {
			rows, _, err := s.Index.Refs(ctx, it.txid)
			if err != nil || rows {
				return err
			}
			m, err := s.Index.Tx(ctx, it.txid)
			if err != nil || m == nil || !m.Blob {
				return err
			}
			marked = true
			return s.Index.SetTxBlob(ctx, it.txid, false, 0)
		})
		stripe.Unlock()
		if err != nil {
			return err
		}
		if marked {
			files = append(files, it)
		}
	}
	if len(files) == 0 {
		return nil
	}
	if err := s.Index.Sync(); err != nil {
		return err
	}
	for _, f := range files {
		removed, err := s.removeBlob(ctx, f.txid)
		if err != nil {
			return err
		}
		if removed {
			f.class.Removed++
			f.class.RemovedBytes += f.bytes
		}
	}
	return nil
}

// gcFiles removes blob files no meta claims, each checked again under its
// stripe.
func (s *Store) gcFiles(ctx context.Context, files []gcItem) error {
	s.lk.fence.RLock()
	defer s.lk.fence.RUnlock()
	for _, f := range files {
		removed, err := s.removeBlob(ctx, f.txid)
		if err != nil {
			return err
		}
		if removed {
			f.class.Removed++
			f.class.RemovedBytes += f.bytes
		}
	}
	return nil
}

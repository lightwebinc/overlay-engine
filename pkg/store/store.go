// Package store is the Go overlay engine's own storage: an INDEX store (the
// outpoint index, small, hot, updated on spend) and a BEEF BLOB store (large,
// written once per transaction, read on lookup and GASP, unlinked by
// retention), behind one URL-scheme factory, Teranode-style.
//
// Backends:
//
//	pebble:///path/to/index     Pebble v2 (default; WAL synced on a timer)
//	sqlite:///path/to/index.db  modernc.org/sqlite, WAL, synchronous=NORMAL, rowid tables
//	file:///path/to/blobs       one file per txid, sharded by txid prefix, temp + rename
//
// Store composes the two into the plain engine.Storage interface. It does NOT
// advertise overlay-admission-v1, so the engine takes its ordinary path (a
// duplicate answers empty arrays, exactly as the TypeScript host does).
//
// Write order: the BEEF blob is written BEFORE the index rows, so a process
// crash never leaves an output without its bytes; a power loss with the blob
// fsync off can (a torn blob, torn.go), and the next start repairs it. Durability is
// a policy: the WAL
// is synced on a timer (bounded loss, recovered from the plane by re-delivery
// and GASP), or on every batch when the timer is 0.
package store

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/overlay-engine/internal/metrics"
)

// Errors.
var (
	// ErrScope is a store created for another chain (genesis) being opened.
	ErrScope = errors.New("store: index was created for another chain")
	// ErrLocked is an index another process holds open.
	ErrLocked = errors.New("store: index is open in another process")
)

// Meta is what the index remembers about the store it belongs to.
type Meta struct {
	Network string `json:"network"`
	Genesis string `json:"genesis"`
	// Created is when the index was created, RFC 3339.
	Created string `json:"created"`
}

// Record is one output row of the index.
type Record struct {
	Topic    string
	Outpoint transaction.Outpoint
	Spent    bool
	// SpendTxid is set once Spent.
	SpendTxid *chainhash.Hash
	// Score orders a topic's outputs for GASP paging: microseconds since the
	// epoch, monotonic within one store process.
	Score       uint64
	BlockHeight uint32
	BlockIdx    uint64
	MerkleRoot  *chainhash.Hash
	MerkleState uint8
	// OutputsConsumed are the outpoints this output's transaction consumed in
	// its topic; ConsumedBy the outputs that later consumed this one.
	OutputsConsumed []transaction.Outpoint
	ConsumedBy      []transaction.Outpoint
	AncillaryTxids  []chainhash.Hash
}

// TxMeta is the index's row per transaction: whether its BEEF blob is held
// and whether every output row of it is spent (a retention candidate).
type TxMeta struct {
	Txid      chainhash.Hash
	Blob      bool
	BlobBytes uint64
	AllSpent  bool
	// ProvenHeight is the height its rows were proven at when the engine
	// removed them (spent, not retained), 0 if they were unproven then.
	ProvenHeight uint32
	// DeletedHeight is the store's best known chain height when its last
	// row was removed, 0 if unknown.
	DeletedHeight uint32
}

// StateUpdate is one merkle-state change for SetMerkleStates.
type StateUpdate struct {
	Topic    string
	Outpoint transaction.Outpoint
	State    uint8
}

// TopicStats are per-topic counts.
type TopicStats struct {
	Outputs uint64 `json:"outputs"`
	Unspent uint64 `json:"unspent"`
}

// Stats is what Index.Stats reports.
type Stats struct {
	Backend string                `json:"index"`
	Topics  map[string]TopicStats `json:"topics"`
	// Transactions is the number of transaction rows; WithBlob those whose
	// BEEF blob is held; Candidates those whose outputs are all spent and
	// whose blob is held (retention looks only at these).
	Transactions uint64 `json:"transactions"`
	WithBlob     uint64 `json:"with_blob"`
	BlobBytes    uint64 `json:"blob_bytes"`
	Candidates   uint64 `json:"candidates"`
	Applied      uint64 `json:"applied"`
}

// Index is the outpoint index. Every method is safe for concurrent use.
// Secondary orderings a backend must serve: (topic, spent, score) for Scan,
// txid for ByTxid, (topic, merkle state) for ByMerkleState and
// (topic, block height) for AtHeight.
type Index interface {
	// Meta reads the scope record; nil when the index is new.
	Meta(ctx context.Context) (*Meta, error)
	SetMeta(ctx context.Context, m Meta) error

	// Get returns the rows of one outpoint, in every topic when topic is nil.
	Get(ctx context.Context, op transaction.Outpoint, topic *string) ([]*Record, error)
	ByTxid(ctx context.Context, txid chainhash.Hash) ([]*Record, error)
	// Scan lists a topic's rows with score >= since in score order, at most
	// limit (0 = no limit), filtered by spent when non-nil. With spent nil
	// the order is the backend's primary key order and since is ignored.
	Scan(ctx context.Context, topic string, since uint64, limit uint32, spent *bool) ([]*Record, error)

	// Insert writes rows that do not exist yet (an existing row is left as
	// is) and the transaction's meta, in one atomic batch.
	Insert(ctx context.Context, recs []*Record, tx *TxMeta) error
	// Delete removes a row; when it was the transaction's last, the
	// transaction's meta records that (tip is the best known height).
	Delete(ctx context.Context, topic string, op transaction.Outpoint, tip uint32) error
	// MarkSpent marks rows spent by spendTxid and flags transactions whose
	// rows are now all spent.
	MarkSpent(ctx context.Context, topic string, ops []transaction.Outpoint, spendTxid chainhash.Hash) error
	SetConsumedBy(ctx context.Context, topic string, op transaction.Outpoint, consumedBy []transaction.Outpoint) error
	SetBlock(ctx context.Context, topic string, op transaction.Outpoint, height uint32, idx uint64) error
	// SetMerkleRoot records the root a transaction's proof computes to, on
	// every row of the transaction; a nil root clears it (unmined).
	SetMerkleRoot(ctx context.Context, txid chainhash.Hash, root *chainhash.Hash, height uint32, idx uint64) error
	ByMerkleState(ctx context.Context, topic string, state uint8, limit uint32) ([]transaction.Outpoint, error)
	AtHeight(ctx context.Context, topic string, height uint32) ([]*Record, error)
	SetMerkleStates(ctx context.Context, updates []StateUpdate) error

	PutApplied(ctx context.Context, txid chainhash.Hash, topic string) error
	HasApplied(ctx context.Context, txid chainhash.Hash, topic string) (bool, error)
	// DeleteApplied forgets that topic applied txid, so the transaction
	// offered again is decided afresh; absent is no error.
	DeleteApplied(ctx context.Context, txid chainhash.Hash, topic string) error
	// Applied lists the transactions topic applied (a full walk of the
	// applied records: an operator's tool, never the admission path).
	Applied(ctx context.Context, topic string) ([]chainhash.Hash, error)
	SetInteraction(ctx context.Context, host, topic string, since float64) error
	// PutReadmit records the outputs of txid that topic may admit again
	// after a torn blob's repair (torn.go), replacing any record;
	// DeleteReadmit forgets it (absent is no error); Readmits visits every
	// record.
	PutReadmit(ctx context.Context, txid chainhash.Hash, topic string, vouts []uint32) error
	DeleteReadmit(ctx context.Context, txid chainhash.Hash, topic string) error
	Readmits(ctx context.Context, fn func(txid chainhash.Hash, topic string, vouts []uint32) error) error
	Interaction(ctx context.Context, host, topic string) (float64, error)

	// Tx reads a transaction's meta; nil when absent.
	Tx(ctx context.Context, txid chainhash.Hash) (*TxMeta, error)
	// SetTxBlob records whether the blob is held (retention clears it).
	SetTxBlob(ctx context.Context, txid chainhash.Hash, present bool, size uint64) error
	// RetentionCandidates lists transactions whose blob is held and whose
	// rows are all spent and all proven (merkle state validated or
	// immutable) at heights no greater than maxHeight, or whose rows the
	// engine removed and that were proven, or removed, at such a height.
	RetentionCandidates(ctx context.Context, maxHeight uint32, limit int) ([]chainhash.Hash, error)
	// Tip and SetTip keep the best chain height the store has seen (SetTip
	// never lowers it).
	Tip(ctx context.Context) (uint32, error)
	SetTip(ctx context.Context, height uint32) error
	// Txs walks every transaction row (consistency checks).
	Txs(ctx context.Context, fn func(TxMeta) error) error
	// Topics lists the topics that have rows.
	Topics(ctx context.Context) ([]string, error)

	Stats(ctx context.Context) (Stats, error)
	// Checkpoint writes a consistent copy of the index into dir (which must
	// not exist).
	Checkpoint(ctx context.Context, dir string) error
	// Flush writes what the index holds in memory to its files, so that a
	// checkpoint right after copies little log.
	Flush() error
	// Sync forces the write-ahead log to disk.
	Sync() error
	Close() error

	// Maintenance (prune.go, gc.go). None of these is on the admission
	// path.

	// Rows streams every row of a topic, spent or not, in key order.
	Rows(ctx context.Context, topic string, fn func(*Record) error) error
	// Expired lists a topic's rows, spent or not, whose score is below
	// before, oldest first, at most limit.
	Expired(ctx context.Context, topic string, before uint64, limit int) ([]*Record, error)
	// Forget removes the named rows of one transaction in one topic and,
	// in the same atomic batch, what then refers to nothing: the topic's
	// applied record of the transaction once none of its rows is left in
	// the topic, if the record was written before appliedBefore
	// (microseconds; a record with no time counts as older than any), and
	// the transaction's meta once no row and no applied record of it is
	// left in any topic (its blob may then go). Removing the last row
	// otherwise records it on the meta as Delete does.
	Forget(ctx context.Context, topic string, txid chainhash.Hash, vouts []uint32, appliedBefore uint64, tip uint32) (Forgotten, error)
	// Refs reports whether any row and any applied record of txid exist,
	// in any topic.
	Refs(ctx context.Context, txid chainhash.Hash) (rows, applied bool, err error)
	// DeleteTx removes a transaction's meta, atomically with the check
	// that no row and no applied record of it is left, and answers the
	// meta it removed (nil when it removed none).
	DeleteTx(ctx context.Context, txid chainhash.Hash) (*TxMeta, error)
	// TxPage lists transaction metas in key order after after (nil: from
	// the first), at most limit.
	TxPage(ctx context.Context, after *chainhash.Hash, limit int) ([]TxMeta, error)
	// AppliedPage lists a topic's applied records in key order after after
	// (nil: from the first), at most limit, each with the time it was
	// written (0 for one written before the index kept times).
	AppliedPage(ctx context.Context, topic string, after *chainhash.Hash, limit int) ([]AppliedRecord, error)
}

// Forgotten is what Index.Forget removed.
type Forgotten struct {
	// Rows is how many of the named rows it removed.
	Rows int
	// Applied: the topic's applied record of the transaction.
	Applied bool
	// Meta: the transaction's meta, nothing being left that refers to the
	// transaction; Blob and BlobBytes are what it said of the blob.
	Meta      bool
	Blob      bool
	BlobBytes uint64
}

// AppliedRecord is one applied record of a topic.
type AppliedRecord struct {
	Txid chainhash.Hash
	// At is when it was written, microseconds since the epoch; 0 when the
	// index kept no time for it.
	At uint64
}

// Blobs is the BEEF blob store, keyed by txid.
type Blobs interface {
	Put(ctx context.Context, txid chainhash.Hash, data []byte) error
	// Get returns nil, nil when absent.
	Get(ctx context.Context, txid chainhash.Hash) ([]byte, error)
	Has(ctx context.Context, txid chainhash.Hash) (bool, error)
	// Delete of an absent blob is not an error.
	Delete(ctx context.Context, txid chainhash.Hash) error
	// Walk visits every blob.
	Walk(ctx context.Context, fn func(txid chainhash.Hash, size int64) error) error
	// Snapshot links or copies every blob into dir (which must not exist).
	Snapshot(ctx context.Context, dir string) (files int, err error)
	// SnapshotOne links or copies txid's blob into a snapshot dir unless it
	// is there already, and answers whether it added it. A directory read
	// that races a rename over the same name may skip that entry (POSIX
	// leaves it unspecified), so a walk alone can miss a live blob; a link
	// by name cannot.
	SnapshotOne(ctx context.Context, dir string, txid chainhash.Hash) (added bool, err error)
	// Temp visits the temporary files a write left behind (a process that
	// died between create and rename) that are older than age, removing
	// each unless dryRun.
	Temp(ctx context.Context, age time.Duration, dryRun bool, fn func(path string, size int64)) error
	// Quarantine sets txid's blob aside where no read, walk or snapshot
	// takes it (a torn blob, torn.go) and answers where it went; "" when
	// there was none.
	Quarantine(ctx context.Context, txid chainhash.Hash) (string, error)
	Close() error
}

// Config is what Open needs.
type Config struct {
	// IndexURL: pebble:///dir or sqlite:///file.db.
	IndexURL string
	// BlobsURL: file:///dir.
	BlobsURL string
	// WALSync is how often Pebble's WAL is synced; 0 syncs every batch.
	WALSync time.Duration
	// BlobFsync fsyncs each blob file before its rename.
	BlobFsync bool
	// CacheMB is the index block cache (Pebble) or page cache (SQLite).
	CacheMB int
	// Network and Genesis scope the store: an index created for another
	// genesis refuses to open (a chain started again means a wipe, not a mix).
	Network string
	Genesis string
	// Metrics may be nil (the CLI).
	Metrics *metrics.Metrics
	// Log receives the torn blobs a read sets aside (torn.go); nil is
	// slog.Default().
	Log *slog.Logger
}

// OpenIndex opens the index named by a URL.
func OpenIndex(ctx context.Context, rawURL string, cfg Config) (Index, error) {
	scheme, path, err := parseURL(rawURL)
	if err != nil {
		return nil, err
	}
	switch scheme {
	case "pebble":
		return openPebble(path, cfg)
	case "sqlite":
		return openSQLite(ctx, path, cfg)
	}
	return nil, fmt.Errorf("store: index URL %q: unknown scheme %q (pebble, sqlite)", rawURL, scheme)
}

// OpenBlobs opens the blob store named by a URL.
func OpenBlobs(rawURL string, cfg Config) (Blobs, error) {
	scheme, path, err := parseURL(rawURL)
	if err != nil {
		return nil, err
	}
	switch scheme {
	case "file":
		return openFileBlobs(path, cfg.BlobFsync)
	}
	return nil, fmt.Errorf("store: blob URL %q: unknown scheme %q (file)", rawURL, scheme)
}

// parseURL accepts scheme:///absolute/path (and scheme://relative/path).
func parseURL(raw string) (scheme, path string, err error) {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" {
		return "", "", fmt.Errorf("store: %q is not a scheme:///path URL", raw)
	}
	p := u.Path
	if u.Host != "" {
		// scheme://relative/path
		p = filepath.Join(u.Host, strings.TrimPrefix(u.Path, "/"))
	}
	if p == "" {
		return "", "", fmt.Errorf("store: %q names no path", raw)
	}
	return strings.ToLower(u.Scheme), filepath.Clean(p), nil
}

// Backend names the backend of a URL, for the build info gauge.
func Backend(raw string) string {
	s, _, err := parseURL(raw)
	if err != nil {
		return "invalid"
	}
	return s
}

// ensureAbsent is a checkpoint destination check.
func ensureAbsent(dir string) error {
	if _, err := os.Stat(dir); err == nil {
		return fmt.Errorf("store: %s already exists", dir)
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return os.MkdirAll(filepath.Dir(dir), 0o750)
}

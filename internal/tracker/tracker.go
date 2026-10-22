// Package tracker is the host's chain tracker: overlay-bridge's header store,
// read over the bridge's header API (default :9178) through the bridge's own
// Go client, with the two questions every admission asks answered from memory
// for a moment.
//
// The engine, the SPV verifier and the root reconciler all read this one
// tracker (ruling #55: the tracker is injected everywhere and asserted
// non-nil at startup).
package tracker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction/chaintracker"
	"github.com/lightwebinc/overlay-bridge/headers/chainclient"
)

// ErrUnknownHeight means the header store does not hold that height yet.
var ErrUnknownHeight = errors.New("tracker: height not in the header store")

// Bridge is a chain tracker backed by an overlay-bridge header API.
type Bridge struct {
	client *chainclient.Client
	base   string
	http   *http.Client

	tipTTL, rootTTL time.Duration
	maxRoots        int

	mu    sync.Mutex
	tip   uint32
	tipAt time.Time
	roots map[uint32]rootEntry
}

type rootEntry struct {
	root chainhash.Hash
	at   time.Time
}

var _ chaintracker.ChainTracker = (*Bridge)(nil)

// NewBridge reads the header API at base (an origin such as
// http://127.0.0.1:9178). A tip is reused for a second and a root that
// verified for thirty seconds, as on the TypeScript host; a root the store
// did not know is never cached, because it may be known a moment later.
func NewBridge(base string) *Bridge {
	h := &http.Client{Timeout: 10 * time.Second}
	return &Bridge{
		client:   &chainclient.Client{Base: base, HTTP: h},
		base:     strings.TrimSuffix(strings.TrimRight(base, "/"), "/v1"),
		http:     h,
		tipTTL:   time.Second,
		rootTTL:  30 * time.Second,
		maxRoots: 10_000,
		roots:    map[uint32]rootEntry{},
	}
}

// IsValidRootForHeight implements chaintracker.ChainTracker.
func (b *Bridge) IsValidRootForHeight(ctx context.Context, root *chainhash.Hash, height uint32) (bool, error) {
	if root == nil {
		return false, nil
	}
	b.mu.Lock()
	e, ok := b.roots[height]
	b.mu.Unlock()
	if ok && time.Since(e.at) < b.rootTTL && e.root.IsEqual(root) {
		return true, nil
	}
	valid, err := b.client.IsValidRootForHeight(ctx, root, height)
	if err != nil || !valid {
		return valid, err
	}
	b.mu.Lock()
	if len(b.roots) >= b.maxRoots {
		b.roots = map[uint32]rootEntry{}
	}
	b.roots[height] = rootEntry{root: *root, at: time.Now()}
	b.mu.Unlock()
	return true, nil
}

// CurrentHeight implements chaintracker.ChainTracker.
func (b *Bridge) CurrentHeight(ctx context.Context) (uint32, error) {
	b.mu.Lock()
	if !b.tipAt.IsZero() && time.Since(b.tipAt) < b.tipTTL {
		h := b.tip
		b.mu.Unlock()
		return h, nil
	}
	b.mu.Unlock()
	return b.FreshHeight(ctx)
}

// FreshHeight asks the store for its tip, never from the cache.
func (b *Bridge) FreshHeight(ctx context.Context) (uint32, error) {
	h, err := b.client.CurrentHeight(ctx)
	if err != nil {
		return 0, err
	}
	b.mu.Lock()
	b.tip, b.tipAt = h, time.Now()
	b.mu.Unlock()
	return h, nil
}

// RootAt returns the merkle root the store holds at height, never from the
// cache. A height the store does not hold is ErrUnknownHeight: a reconciler
// must skip it, never read it as "every root here is wrong" (the trap the
// bridge client's own doc comment warns of).
func (b *Bridge) RootAt(ctx context.Context, height uint32) (*chainhash.Hash, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("%s/v1/root/%d", b.base, height), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	resp, err := b.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusNotFound:
		return nil, ErrUnknownHeight
	default:
		return nil, fmt.Errorf("tracker: root at %d: status %d", height, resp.StatusCode)
	}
	var body struct {
		MerkleRoot string `json:"merkleRoot"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return nil, fmt.Errorf("tracker: root at %d: %w", height, err)
	}
	return chainhash.NewHashFromHex(body.MerkleRoot)
}

// Timed wraps a tracker and adds the time spent in it to a running total, so
// a verification's merkle/root share can be told apart from its scripts.
type Timed struct {
	Inner chaintracker.ChainTracker
	mu    sync.Mutex
	spent time.Duration
}

// IsValidRootForHeight implements chaintracker.ChainTracker.
func (t *Timed) IsValidRootForHeight(ctx context.Context, root *chainhash.Hash, height uint32) (bool, error) {
	start := time.Now()
	ok, err := t.Inner.IsValidRootForHeight(ctx, root, height)
	t.add(time.Since(start))
	return ok, err
}

// CurrentHeight implements chaintracker.ChainTracker.
func (t *Timed) CurrentHeight(ctx context.Context) (uint32, error) {
	start := time.Now()
	h, err := t.Inner.CurrentHeight(ctx)
	t.add(time.Since(start))
	return h, err
}

func (t *Timed) add(d time.Duration) {
	t.mu.Lock()
	t.spent += d
	t.mu.Unlock()
}

// Spent is the total time spent in the inner tracker so far.
func (t *Timed) Spent() time.Duration {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.spent
}

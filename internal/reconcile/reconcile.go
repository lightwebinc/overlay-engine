// Package reconcile drives engine.Storage.ReconcileMerkleRoot per topic from
// the BRC-135 header lane (ruling #55): every time the bridge's header store
// reports a new tip, the roots of the last Depth heights are re-read and
// handed to storage for every carried topic, so an output proven in a block
// that left the best chain becomes Invalidated and one whose root matches
// becomes Validated.
//
// A height the store does not hold is SKIPPED, never reconciled: "no header
// yet" must not read as "every root at this height is wrong".
package reconcile

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"

	"github.com/lightwebinc/overlay-engine/internal/metrics"
	"github.com/lightwebinc/overlay-engine/internal/tracker"
)

// Headers is the part of the bridge tracker the reconciler reads.
type Headers interface {
	FreshHeight(ctx context.Context) (uint32, error)
	RootAt(ctx context.Context, height uint32) (*chainhash.Hash, error)
}

// Storage is the part of the store it writes: the roots, and the tip it
// learned them against (retention dates removed rows by it).
type Storage interface {
	ReconcileMerkleRoot(ctx context.Context, topic string, blockHeight uint32, merkleRoot *chainhash.Hash) error
	SeenHeight(ctx context.Context, height uint32)
}

// Reconciler re-reads recent roots on each new tip.
type Reconciler struct {
	Headers Headers
	Storage Storage
	Topics  []string
	// Depth is how many heights below the tip are re-reconciled; 0 disables.
	Depth   uint32
	Every   time.Duration
	Metrics *metrics.Metrics
	Log     *slog.Logger

	lastTip uint32
}

// Run polls until ctx ends.
func (r *Reconciler) Run(ctx context.Context) {
	if r.Depth == 0 {
		return
	}
	t := time.NewTicker(r.Every)
	defer t.Stop()
	for {
		if err := r.Once(ctx); err != nil && ctx.Err() == nil {
			r.Log.Warn("root reconciliation failed", "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// Once reconciles the window below the current tip if the tip moved.
func (r *Reconciler) Once(ctx context.Context) error {
	tip, err := r.Headers.FreshHeight(ctx)
	if err != nil {
		return err
	}
	if tip == r.lastTip && r.lastTip != 0 {
		return nil
	}
	r.Storage.SeenHeight(ctx, tip)
	from := uint32(0)
	if tip > r.Depth {
		from = tip - r.Depth
	}
	var firstErr error
	for h := from; h <= tip; h++ {
		root, err := r.Headers.RootAt(ctx, h)
		if errors.Is(err, tracker.ErrUnknownHeight) {
			r.Metrics.Reconciles.WithLabelValues("unknown").Inc()
			continue
		}
		if err != nil {
			r.Metrics.Reconciles.WithLabelValues("error").Inc()
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		for _, topic := range r.Topics {
			if err := r.Storage.ReconcileMerkleRoot(ctx, topic, h, root); err != nil {
				r.Metrics.Reconciles.WithLabelValues("error").Inc()
				if firstErr == nil {
					firstErr = err
				}
				continue
			}
			r.Metrics.Reconciles.WithLabelValues("ok").Inc()
		}
	}
	if firstErr == nil {
		r.lastTip = tip
		r.Metrics.ReconcileTip.Set(float64(tip))
	}
	return firstErr
}

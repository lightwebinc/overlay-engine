package store

import (
	"time"

	"github.com/lightwebinc/overlay-engine/internal/metrics"
)

// storeMetrics is the nil-safe view of the host's registry the store writes
// to (the CLI opens a store with no registry at all).
type storeMetrics struct{ m *metrics.Metrics }

func newStoreMetrics(m *metrics.Metrics) *storeMetrics { return &storeMetrics{m: m} }

func (s *storeMetrics) op(name string, d time.Duration) {
	if s == nil || s.m == nil {
		return
	}
	s.m.StoreOps.WithLabelValues(name).Observe(d.Seconds())
}

func (s *storeMetrics) walSync(d time.Duration) {
	if s == nil || s.m == nil {
		return
	}
	s.m.StoreWALSyncs.Inc()
	s.m.StoreWALSync.Observe(d.Seconds())
}

func (s *storeMetrics) torn(reason, result string) {
	if s == nil || s.m == nil {
		return
	}
	s.m.StoreBlobTorn.WithLabelValues(reason, result).Inc()
}

func (s *storeMetrics) retention(result string, unlinked int, bytes uint64, candidates int, d time.Duration) {
	if s == nil || s.m == nil {
		return
	}
	s.m.RetentionRuns.WithLabelValues(result).Inc()
	s.m.RetentionUnlinked.Add(float64(unlinked))
	s.m.RetentionBytes.Add(float64(bytes))
	s.m.RetentionCandidates.Set(float64(candidates))
	s.m.RetentionRun.Observe(d.Seconds())
}

func (s *storeMetrics) checkpoint(result string, pause time.Duration) {
	if s == nil || s.m == nil {
		return
	}
	s.m.Checkpoints.WithLabelValues(result).Inc()
	if pause > 0 {
		s.m.CheckpointPause.Observe(pause.Seconds())
	}
}

func (s *storeMetrics) prune(result string, res *PruneResult, d time.Duration) {
	if s == nil || s.m == nil {
		return
	}
	s.m.PruneRuns.WithLabelValues(result).Inc()
	s.m.PruneRun.Observe(d.Seconds())
	for t, n := range res.Topics {
		s.m.PrunedOutputs.WithLabelValues(t).Add(float64(n.Outputs))
		s.m.PrunedApplied.WithLabelValues(t).Add(float64(n.Applied))
		s.m.PruneOldestSecond.WithLabelValues(t).Set(max(0, n.OldestSeconds))
	}
	s.m.PrunedTxs.Add(float64(res.Transactions))
	s.m.PrunedBlobBytes.Add(float64(res.BlobBytes))
}

func (s *storeMetrics) gc(result string, res *GCResult) {
	if s == nil || s.m == nil {
		return
	}
	mode := "delete"
	if res.DryRun {
		mode = "dry-run"
	}
	s.m.GCRuns.WithLabelValues(mode, result).Inc()
	if res.DryRun {
		return
	}
	for class, c := range res.classes() {
		if c.Removed > 0 {
			s.m.GCRemoved.WithLabelValues(class).Add(float64(c.Removed))
			s.m.GCBytes.WithLabelValues(class).Add(float64(c.RemovedBytes))
		}
	}
}

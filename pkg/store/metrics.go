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

func (s *storeMetrics) checkpoint(result string) {
	if s == nil || s.m == nil {
		return
	}
	s.m.Checkpoints.WithLabelValues(result).Inc()
}

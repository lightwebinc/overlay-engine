package store

import (
	"context"

	"github.com/bsv-blockchain/go-sdk/chainhash"
)

// StatsReport is the index's counts and, when asked, the blob files.
type StatsReport struct {
	Stats
	Meta *Meta `json:"scope,omitempty"`
	// Files and FileBytes are the blob files on disk (Files -1: not
	// counted).
	Files     int64 `json:"files"`
	FileBytes int64 `json:"file_bytes"`
}

// Stats counts the index and, with files, walks the blob files: what
// `store stats` prints, from a stopped engine's store or a running one's.
func (s *Store) Stats(ctx context.Context, files bool) (StatsReport, error) {
	st, err := s.Index.Stats(ctx)
	out := StatsReport{Stats: st, Files: -1}
	if err != nil {
		return out, err
	}
	out.Meta, _ = s.Index.Meta(ctx)
	if !files {
		return out, nil
	}
	out.Files = 0
	err = s.Blobs.Walk(ctx, func(_ chainhash.Hash, size int64) error {
		out.Files++
		out.FileBytes += size
		return nil
	})
	return out, err
}

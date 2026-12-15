package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"syscall"
	"time"
)

// A checkpoint is one directory:
//
//	index/            the index (Pebble checkpoint; SQLite VACUUM INTO index.db)
//	blobs/            hard links to the blobs (when asked for)
//	states/<name>/    each state directory kept beside the index (a module's
//	                  rows journal, its payment ledger), as it was at the
//	                  instant the index was copied
//	checkpoint.json   the manifest, written last: a directory without it is
//	                  not a complete checkpoint
//
// The index and the state directories are one instant: admissions are held
// (the host's pipeline: those in flight leave the engine, none enters) and
// every other index write too (writes, locks.go) while the index is copied
// and each state file is hard-linked and its length taken; then everything
// runs again, and each state file's content up to that length is copied
// out of the link. That is exact because a module's state files are only
// appended to or replaced whole by a rename (bcommon's journals and
// ledgers, the bbox, bstore, bsecret and blogs modules): the first bytes of
// an inode never change. The pause is the index copy (the index flushes its
// memory first, so the copy is links and a short log) and a link per state
// file. Both are made in a staging directory beside the index (on its
// mount: a link never crosses one, and a service's own bind mounts make the
// backup directory another), then moved or copied into the checkpoint once
// the pause is over. The blob snapshot follows, outside the pause; no blob
// is deleted until the checkpoint ends (fence), so it holds every blob the
// index copy refers to.

// Checkpoint names.
const (
	ManifestFile  = "checkpoint.json"
	StatesDir     = "states"
	manifestOneV1 = 1
	// StagingDir is made beside the index directory (the SQLite file's
	// directory) for the pause's links, and removed after each checkpoint.
	StagingDir = ".checkpoint-staging"
)

// CheckpointOptions say what a checkpoint holds beside the index.
type CheckpointOptions struct {
	// Blobs hard-links the blob store into blobs/.
	Blobs bool
	// States are the directories of state kept beside the index, by name
	// (a module's): each is copied into states/<name> at the instant of
	// the index copy.
	States map[string]string
	// Hold, when set, holds admissions for that instant: it returns once
	// every admission in flight has left the engine and none can enter,
	// with the release (the host's pipeline).
	Hold func() (release func())
	// Version is the engine's, for the manifest.
	Version string
}

// Manifest is a checkpoint's checkpoint.json.
type Manifest struct {
	Format  int    `json:"format"`
	Engine  string `json:"engine,omitempty"`
	Created string `json:"created"`
	// Index is the backend: pebble or sqlite.
	Index     string `json:"index"`
	Blobs     bool   `json:"blobs"`
	BlobFiles int    `json:"blob_files"`
	// States are the state directories copied, by name.
	States map[string]StateCopy `json:"states"`
	// PauseMS is how long admissions and index writes were held.
	PauseMS float64 `json:"pause_ms"`
	TookMS  float64 `json:"took_ms"`
}

// StateCopy is one state directory in a checkpoint.
type StateCopy struct {
	// Dir is where it was copied from.
	Dir string `json:"dir"`
	// Absent: the directory did not exist (a module that has written no
	// state yet).
	Absent bool  `json:"absent,omitempty"`
	Files  int   `json:"files"`
	Bytes  int64 `json:"bytes"`
}

// CheckpointResult is what Checkpoint wrote.
type CheckpointResult struct {
	Dir string `json:"dir"`
	Manifest
}

// Checkpoint writes a checkpoint into dir, which must not exist. On a
// failure it removes what it wrote.
func (s *Store) Checkpoint(ctx context.Context, dir string, o CheckpointOptions) (CheckpointResult, error) {
	start := time.Now()
	res, err := s.checkpoint(ctx, dir, o)
	result := "ok"
	if err != nil {
		result = "error"
	}
	s.m.checkpoint(result, time.Duration(res.PauseMS*float64(time.Millisecond)))
	s.m.op("checkpoint", time.Since(start))
	return res, err
}

func (s *Store) checkpoint(ctx context.Context, dir string, o CheckpointOptions) (res CheckpointResult, err error) {
	start := time.Now()
	res.Dir = dir
	res.Format, res.Engine, res.Index, res.Blobs = manifestOneV1, o.Version, Backend(s.indexURL), o.Blobs
	s.ckpt.Lock()
	defer s.ckpt.Unlock()
	if err := ensureAbsent(dir); err != nil {
		return res, err
	}
	if err := os.Mkdir(dir, 0o750); err != nil {
		return res, err
	}
	defer func() {
		if err != nil {
			_ = os.RemoveAll(dir)
		}
	}()
	// The pause's links are made beside the index; one checkpoint at a
	// time, so whatever is there is a dead one's.
	_, ipath, err := parseURL(s.indexURL)
	if err != nil {
		return res, err
	}
	stage := filepath.Join(filepath.Dir(ipath), StagingDir)
	if err := os.RemoveAll(stage); err != nil {
		return res, err
	}
	if err := os.Mkdir(stage, 0o750); err != nil {
		return res, err
	}
	defer func() { _ = os.RemoveAll(stage) }()
	// No blob is deleted from here to the end.
	s.lk.fence.Lock()
	defer s.lk.fence.Unlock()
	// What the index holds in memory goes to its files first, outside the
	// pause, so the copy in the pause is links and a short log.
	if err := s.Index.Flush(); err != nil {
		return res, fmt.Errorf("store: flush before the checkpoint: %w", err)
	}

	held := time.Now()
	var caps []captured
	// The pause, in a function of its own so both releases are deferred: a
	// panic in it that the host recovers (a route's, internal/safe) must
	// not leave admissions held and every index write waiting for ever.
	err = func() error {
		if o.Hold != nil {
			defer o.Hold()()
		}
		s.lk.writes.Lock()
		defer s.lk.writes.Unlock()
		if err := s.Index.Checkpoint(ctx, filepath.Join(stage, "index")); err != nil {
			return err
		}
		var err error
		caps, err = captureStates(o.States, filepath.Join(stage, "states"), filepath.Join(dir, StatesDir))
		return err
	}()
	res.PauseMS = ms(time.Since(held))
	if err != nil {
		return res, err
	}

	if res.States, err = finishStates(caps, o.States); err != nil {
		return res, err
	}
	if err := moveTree(filepath.Join(stage, "index"), filepath.Join(dir, "index")); err != nil {
		return res, err
	}
	if o.Blobs {
		blobs := filepath.Join(dir, "blobs")
		if res.BlobFiles, err = s.Blobs.Snapshot(ctx, blobs); err != nil {
			return res, err
		}
		// The walk can skip a blob an admission renames over in the same
		// moment, so every blob the index claims is linked by name too.
		// Every claim the index copy holds is still in the live index: a
		// claim is dropped only under fence, which is held here.
		if err := s.Index.Txs(ctx, func(m TxMeta) error {
			if !m.Blob {
				return nil
			}
			added, err := s.Blobs.SnapshotOne(ctx, blobs, m.Txid)
			if added {
				res.BlobFiles++
			}
			return err
		}); err != nil {
			return res, fmt.Errorf("store: blobs the index claims: %w", err)
		}
	}
	res.Created = time.Now().UTC().Format(time.RFC3339Nano)
	res.TookMS = ms(time.Since(start))
	if err := writeManifest(dir, res.Manifest); err != nil {
		return res, err
	}
	return res, nil
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

// captured is one state file taken in the pause: linked into the staging
// directory with its length then, or (on a filesystem that refuses the
// link) copied whole into place.
type captured struct {
	name  string // the state's name
	rel   string // path under the state directory
	stage string // the link; "" when copied in the pause
	dst   string
	size  int64
	mode  fs.FileMode
	dir   bool
}

// captureStates takes every state directory's files in the pause.
func captureStates(states map[string]string, stage, out string) ([]captured, error) {
	names := make([]string, 0, len(states))
	for n := range states {
		names = append(names, n)
	}
	sort.Strings(names)
	var caps []captured
	for _, name := range names {
		src := states[name]
		if _, err := os.Stat(src); errors.Is(err, fs.ErrNotExist) {
			continue // absent: finishStates records it
		} else if err != nil {
			return nil, err
		}
		// A module's background work may create or rename a file during
		// the walk (a journal rewritten to a temporary name and renamed
		// over the old): a file gone before it is linked was replaced by
		// one the walk takes, or by nothing a module reads.
		err := filepath.WalkDir(src, func(path string, d fs.DirEntry, err error) error {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			if err != nil {
				return err
			}
			rel, err := filepath.Rel(src, path)
			if err != nil {
				return err
			}
			info, err := d.Info()
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			if err != nil {
				return err
			}
			c := captured{name: name, rel: rel, dst: filepath.Join(out, name, rel), mode: info.Mode().Perm()}
			switch {
			case d.IsDir():
				c.dir = true
				caps = append(caps, c)
				return nil
			case !info.Mode().IsRegular():
				return nil // a socket or a link is no state of ours
			}
			c.stage = filepath.Join(stage, name, rel)
			if err := os.MkdirAll(filepath.Dir(c.stage), 0o700); err != nil {
				return err
			}
			if err := os.Link(path, c.stage); errors.Is(err, fs.ErrNotExist) {
				return nil
			} else if err != nil {
				// Another filesystem: copy it whole, now.
				c.stage = ""
				if err := os.MkdirAll(filepath.Dir(c.dst), 0o700); err != nil {
					return err
				}
				n, err := copyPrefix(path, c.dst, -1, c.mode)
				if errors.Is(err, fs.ErrNotExist) {
					return nil
				}
				if err != nil {
					return err
				}
				c.size = n
				caps = append(caps, c)
				return nil
			}
			st, err := os.Lstat(c.stage)
			if err != nil {
				return err
			}
			c.size = st.Size()
			caps = append(caps, c)
			return nil
		})
		if err != nil {
			return nil, fmt.Errorf("store: state %s (%s): %w", name, src, err)
		}
	}
	return caps, nil
}

// finishStates copies each linked file's content up to its length, then
// drops the link, and answers what each state directory held.
func finishStates(caps []captured, states map[string]string) (map[string]StateCopy, error) {
	out := make(map[string]StateCopy, len(states))
	for name, dir := range states {
		out[name] = StateCopy{Dir: dir, Absent: true}
	}
	for _, c := range caps {
		sc := out[c.name]
		sc.Absent = false
		if c.dir {
			if err := os.MkdirAll(c.dst, 0o700); err != nil {
				return nil, err
			}
			if err := os.Chmod(c.dst, c.mode|0o700); err != nil {
				return nil, err
			}
			out[c.name] = sc
			continue
		}
		if c.stage != "" {
			if err := os.MkdirAll(filepath.Dir(c.dst), 0o700); err != nil {
				return nil, err
			}
			if _, err := copyPrefix(c.stage, c.dst, c.size, c.mode); err != nil {
				return nil, fmt.Errorf("store: state %s %s: %w", c.name, c.rel, err)
			}
			if err := os.Remove(c.stage); err != nil {
				return nil, err
			}
		}
		sc.Files++
		sc.Bytes += c.size
		out[c.name] = sc
	}
	return out, nil
}

// moveTree renames src to dst, or copies it there when they are on two
// mounts (the staged index into a backup directory a service mounts apart).
func moveTree(src, dst string) error {
	err := os.Rename(src, dst)
	var le *os.LinkError
	if err == nil || !errors.As(err, &le) || !errors.Is(le.Err, syscall.EXDEV) {
		return err
	}
	return copyTree(src, dst, nil)
}

// copyPrefix copies the first n bytes of src (all of it when n < 0) into
// a new file dst with mode, synced, and answers how many it copied. A file
// shorter than n is an error: a state file is never shortened in place.
func copyPrefix(src, dst string, n int64, mode fs.FileMode) (int64, error) {
	in, err := os.Open(src)
	if err != nil {
		return 0, err
	}
	defer func() { _ = in.Close() }()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_EXCL|os.O_WRONLY, mode)
	if err != nil {
		return 0, err
	}
	var copied int64
	if n < 0 {
		copied, err = io.Copy(out, in)
	} else {
		copied, err = io.CopyN(out, in, n)
		if errors.Is(err, io.EOF) {
			err = fmt.Errorf("%s holds %d bytes, fewer than the %d it held at the checkpoint's instant (a state file must only be appended to or replaced whole)", src, copied, n)
		}
	}
	if err == nil {
		err = out.Sync()
	}
	if cerr := out.Close(); err == nil {
		err = cerr
	}
	return copied, err
}

func writeManifest(dir string, m Manifest) error {
	b, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	tmp := filepath.Join(dir, "."+ManifestFile)
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o640)
	if err != nil {
		return err
	}
	if _, err := f.Write(append(b, '\n')); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, filepath.Join(dir, ManifestFile)); err != nil {
		return err
	}
	return syncDir(dir)
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer func() { _ = d.Close() }()
	return d.Sync()
}

// ReadManifest reads a checkpoint's manifest; nil, nil for a checkpoint
// written before manifests (an index and blobs, no state).
func ReadManifest(dir string) (*Manifest, error) {
	b, err := os.ReadFile(filepath.Join(dir, ManifestFile))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var m Manifest
	if err := json.Unmarshal(b, &m); err != nil {
		return nil, fmt.Errorf("store: %s: %w", filepath.Join(dir, ManifestFile), err)
	}
	if m.Format != manifestOneV1 {
		return nil, fmt.Errorf("store: %s: format %d is not one this engine reads", filepath.Join(dir, ManifestFile), m.Format)
	}
	return &m, nil
}

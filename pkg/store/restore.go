package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
)

// Restore puts a checkpoint back in place, the index and the state
// directories together, with the engine stopped:
//
//   - the index: the one in place is moved aside (<path>.pre-restore-<Aside>)
//     and the checkpoint's copied in (a Pebble table hard-linked: tables are
//     never written again);
//   - the blobs: each blob of the checkpoint the store lacks is linked back
//     in; blobs written since stay, and gc removes those no row refers to;
//   - each state directory: the one in place is moved aside and the
//     checkpoint's copied in, except the files named in KeepLive (a
//     module's payment ledger records money received, not the overlay's
//     state: the live one is kept when it continues the checkpoint's, so a
//     restore never forgets a payment).
//
// Catch-up then brings what the peers admitted since (the cursors are the
// checkpoint's), and ordered replay the chain applications' topics.

// RestoreOptions say where a checkpoint goes back to.
type RestoreOptions struct {
	IndexURL string
	BlobsURL string
	// States are the state directories as configured now, by name. A
	// state the checkpoint holds that is not named here goes back where it
	// was copied from.
	States map[string]string
	// KeepLive are file names kept from the live state directory when they
	// continue the checkpoint's copy (the payment ledgers).
	KeepLive []string
	// Aside is the suffix of what is moved out of the way.
	Aside string
}

// RestoreResult is what Restore did.
type RestoreResult struct {
	// Manifest is nil for a checkpoint written before manifests.
	Manifest    *Manifest                `json:"manifest"`
	Index       string                   `json:"index"`
	IndexAside  string                   `json:"index_aside,omitempty"`
	BlobsLinked int                      `json:"blobs_linked"`
	BlobsHeld   int                      `json:"blobs_held"`
	States      map[string]RestoredState `json:"states"`
	Warnings    []string                 `json:"warnings,omitempty"`
}

// RestoredState is one state directory put back.
type RestoredState struct {
	Dir   string `json:"dir"`
	Aside string `json:"aside,omitempty"`
	Files int    `json:"files"`
	// KeptLive are the files kept from the live directory.
	KeptLive []string `json:"kept_live,omitempty"`
	// Absent: the checkpoint holds no such directory (the module had
	// written nothing): none is left in place.
	Absent bool `json:"absent,omitempty"`
}

// Restore restores the checkpoint in dir.
func Restore(ctx context.Context, dir string, o RestoreOptions) (RestoreResult, error) {
	res := RestoreResult{States: map[string]RestoredState{}}
	if o.Aside == "" {
		return res, errors.New("store: restore needs a suffix for what it moves aside")
	}
	m, err := ReadManifest(dir)
	if err != nil {
		return res, err
	}
	res.Manifest = m
	if m == nil {
		res.Warnings = append(res.Warnings, "the checkpoint has no manifest (written before v0.12.0): the index and the blobs are restored, no module state")
	}
	scheme, ipath, err := parseURL(o.IndexURL)
	if err != nil {
		return res, err
	}
	_, bpath, err := parseURL(o.BlobsURL)
	if err != nil {
		return res, err
	}
	src := filepath.Join(dir, "index")
	if m != nil && m.Index != scheme {
		return res, fmt.Errorf("store: the checkpoint holds a %s index; OVERLAY_STORE_INDEX is %s", m.Index, scheme)
	}
	// A running engine holds a Pebble index locked.
	if scheme == "pebble" {
		if _, err := os.Stat(ipath); err == nil {
			idx, err := openPebble(ipath, Config{CacheMB: 8})
			if err != nil {
				return res, fmt.Errorf("store: the index in place does not open (stop the engine first): %w", err)
			}
			_ = idx.Close()
		}
	}

	// The index.
	res.Index = ipath
	switch scheme {
	case "pebble":
		if _, err := os.Stat(filepath.Join(src, "OPTIONS")); err != nil {
			if matches, _ := filepath.Glob(filepath.Join(src, "OPTIONS-*")); len(matches) == 0 {
				return res, fmt.Errorf("store: %s is not a Pebble checkpoint", src)
			}
		}
		if res.IndexAside, err = moveAside(ipath, o.Aside); err != nil {
			return res, err
		}
		if err := copyTree(src, ipath, func(name string) bool { return strings.HasSuffix(name, ".sst") }); err != nil {
			return res, err
		}
	case "sqlite":
		db := filepath.Join(src, "index.db")
		if _, err := os.Stat(db); err != nil {
			return res, fmt.Errorf("store: %s is not a SQLite checkpoint: %w", src, err)
		}
		if res.IndexAside, err = moveAside(ipath, o.Aside); err != nil {
			return res, err
		}
		for _, side := range []string{"-wal", "-shm"} {
			if _, err := moveAside(ipath+side, o.Aside); err != nil {
				return res, err
			}
		}
		if err := os.MkdirAll(filepath.Dir(ipath), 0o750); err != nil {
			return res, err
		}
		if _, err := copyPrefix(db, ipath, -1, 0o640); err != nil {
			return res, err
		}
	default:
		return res, fmt.Errorf("store: cannot restore a %s index", scheme)
	}
	owner(filepath.Join(dir, "index"), ipath)

	// The blobs the store lacks.
	if bsrc := filepath.Join(dir, "blobs"); exists(bsrc) {
		if !exists(bpath) {
			if err := os.MkdirAll(bpath, 0o750); err != nil {
				return res, err
			}
			ownerOne(bsrc, bpath)
		}
		if err := filepath.WalkDir(bsrc, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			rel, err := filepath.Rel(bsrc, path)
			if err != nil {
				return err
			}
			dst := filepath.Join(bpath, rel)
			if d.IsDir() {
				if !exists(dst) {
					if err := os.MkdirAll(dst, 0o750); err != nil {
						return err
					}
					ownerOne(path, dst)
				}
				return nil
			}
			if exists(dst) {
				res.BlobsHeld++
				return nil
			}
			if err := os.Link(path, dst); err != nil {
				if err := copyFile(path, dst); err != nil {
					return err
				}
				ownerOne(path, dst)
			}
			res.BlobsLinked++
			return nil
		}); err != nil {
			return res, err
		}
	} else {
		res.Warnings = append(res.Warnings, "the checkpoint holds no blobs (-no-blobs): every blob its index names must still be in the blob store (store check says)")
	}

	// The state directories.
	if m == nil {
		return res, nil
	}
	names := make([]string, 0, len(m.States))
	for n := range m.States {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, name := range names {
		sc := m.States[name]
		dst := sc.Dir
		if d, ok := o.States[name]; ok && d != "" {
			dst = d
		}
		rs := RestoredState{Dir: dst, Absent: sc.Absent}
		if rs.Aside, err = moveAside(dst, o.Aside); err != nil {
			return res, err
		}
		if !sc.Absent {
			ssrc := filepath.Join(dir, StatesDir, name)
			if err := copyTree(ssrc, dst, nil); err != nil {
				return res, fmt.Errorf("store: state %s: %w", name, err)
			}
			owner(ssrc, dst)
			_ = filepath.WalkDir(dst, func(_ string, d fs.DirEntry, err error) error {
				if err == nil && !d.IsDir() {
					rs.Files++
				}
				return nil
			})
			if rs.Aside != "" {
				for _, keep := range o.KeepLive {
					kept, warn, err := keepLive(filepath.Join(rs.Aside, keep), filepath.Join(dst, keep))
					if err != nil {
						return res, err
					}
					if kept {
						rs.KeptLive = append(rs.KeptLive, keep)
					}
					if warn != "" {
						res.Warnings = append(res.Warnings, fmt.Sprintf("state %s: %s", name, warn))
					}
				}
			}
		}
		res.States[name] = rs
	}
	for name, d := range o.States {
		if _, ok := m.States[name]; !ok {
			res.Warnings = append(res.Warnings, fmt.Sprintf("state %s (%s) is configured but not in the checkpoint: left as it is", name, d))
		}
	}
	return res, nil
}

// keepLive puts the live copy of a ledger over the checkpoint's when it
// continues it (the checkpoint's bytes are its first bytes).
func keepLive(live, restored string) (kept bool, warn string, err error) {
	lb, err := os.ReadFile(live)
	if errors.Is(err, fs.ErrNotExist) {
		return false, "", nil
	}
	if err != nil {
		return false, "", err
	}
	rb, err := os.ReadFile(restored)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return false, "", err
	}
	if !bytes.HasPrefix(lb, rb) {
		return false, fmt.Sprintf("the live %s does not continue the checkpoint's: the checkpoint's is restored, the live one is in %s",
			filepath.Base(live), filepath.Dir(live)), nil
	}
	if len(lb) == len(rb) {
		return false, "", nil
	}
	info, err := os.Stat(live)
	if err != nil {
		return false, "", err
	}
	tmp := restored + ".live"
	if _, err := copyPrefix(live, tmp, -1, info.Mode().Perm()); err != nil {
		return false, "", err
	}
	owner(live, tmp)
	return true, "", os.Rename(tmp, restored)
}

// moveAside renames path to path.pre-restore-<suffix> when it exists, and
// answers the new name ("" when there was nothing).
func moveAside(path, suffix string) (string, error) {
	if !exists(path) {
		return "", nil
	}
	aside := path + ".pre-restore-" + suffix
	if exists(aside) {
		return "", fmt.Errorf("store: %s already exists", aside)
	}
	return aside, os.Rename(path, aside)
}

func exists(path string) bool {
	_, err := os.Lstat(path)
	return err == nil
}

// copyTree copies the regular files and directories under src into dst
// (which must not exist), hard-linking a file link names.
func copyTree(src, dst string, link func(name string) bool) error {
	if exists(dst) {
		return fmt.Errorf("store: %s already exists", dst)
	}
	return filepath.WalkDir(src, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		to := filepath.Join(dst, rel)
		info, err := d.Info()
		if err != nil {
			return err
		}
		if d.IsDir() {
			return os.MkdirAll(to, info.Mode().Perm()|0o700)
		}
		if !info.Mode().IsRegular() {
			return nil
		}
		if link != nil && link(d.Name()) {
			if err := os.Link(path, to); err == nil {
				return nil
			}
		}
		_, err = copyPrefix(path, to, -1, info.Mode().Perm())
		return err
	})
}

// owner gives dst (a tree) the owner of src when this process may (a root
// operator restoring for the engine's user); otherwise it does nothing.
func owner(src, dst string) {
	uid, gid, ok := ownerOf(src)
	if !ok {
		return
	}
	_ = filepath.WalkDir(dst, func(path string, _ fs.DirEntry, err error) error {
		if err == nil {
			_ = os.Lchown(path, uid, gid)
		}
		return nil
	})
}

// ownerOne is owner for one file or directory.
func ownerOne(src, dst string) {
	if uid, gid, ok := ownerOf(src); ok {
		_ = os.Lchown(dst, uid, gid)
	}
}

func ownerOf(src string) (uid, gid int, ok bool) {
	if os.Geteuid() != 0 {
		return 0, 0, false
	}
	info, err := os.Stat(src)
	if err != nil {
		return 0, 0, false
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return 0, 0, false
	}
	return int(st.Uid), int(st.Gid), true
}

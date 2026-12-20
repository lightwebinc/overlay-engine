package store

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
)

// fileBlobs keeps one file per transaction, <root>/ab/cd/<txid>.beef with
// the txid in display hex (what an operator searches for), written to a
// temporary name in the same directory and renamed into place, so a reader
// sees a whole blob or none. With fsync on, the file is synced before the
// rename (about 1.5 ms on a consumer NVMe); off, a process crash loses
// nothing (the page cache survives) and a power loss can leave a renamed
// file without its data, a torn blob the store repairs on read (torn.go).
type fileBlobs struct {
	root  string
	fsync bool
}

const blobExt = ".beef"

func openFileBlobs(root string, fsync bool) (*fileBlobs, error) {
	if err := os.MkdirAll(root, 0o750); err != nil {
		return nil, fmt.Errorf("store: %w", err)
	}
	return &fileBlobs{root: root, fsync: fsync}, nil
}

func (f *fileBlobs) path(txid chainhash.Hash) (dir, file string) {
	hex := txid.String()
	dir = filepath.Join(f.root, hex[:2], hex[2:4])
	return dir, filepath.Join(dir, hex+blobExt)
}

func (f *fileBlobs) Put(_ context.Context, txid chainhash.Hash, data []byte) error {
	dir, path := f.path(txid)
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, tmpPrefix+"*")
	if err != nil {
		return err
	}
	name := tmp.Name()
	fail := func(err error) error {
		_ = tmp.Close()
		_ = os.Remove(name)
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		return fail(err)
	}
	if f.fsync {
		if err := tmp.Sync(); err != nil {
			return fail(err)
		}
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(name)
		return err
	}
	if err := os.Chmod(name, 0o640); err != nil {
		_ = os.Remove(name)
		return err
	}
	if err := os.Rename(name, path); err != nil {
		_ = os.Remove(name)
		return err
	}
	if f.fsync {
		if d, err := os.Open(dir); err == nil {
			_ = d.Sync()
			_ = d.Close()
		}
	}
	return nil
}

func (f *fileBlobs) Get(_ context.Context, txid chainhash.Hash) ([]byte, error) {
	_, path := f.path(txid)
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	return b, err
}

func (f *fileBlobs) Has(_ context.Context, txid chainhash.Hash) (bool, error) {
	_, path := f.path(txid)
	_, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	return err == nil, err
}

func (f *fileBlobs) Delete(_ context.Context, txid chainhash.Hash) error {
	_, path := f.path(txid)
	err := os.Remove(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

func (f *fileBlobs) Walk(ctx context.Context, fn func(txid chainhash.Hash, size int64) error) error {
	return filepath.WalkDir(f.root, func(_ string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if d.IsDir() || !strings.HasSuffix(d.Name(), blobExt) || strings.HasPrefix(d.Name(), tmpPrefix) {
			return nil
		}
		h, herr := chainhash.NewHashFromHex(strings.TrimSuffix(d.Name(), blobExt))
		if herr != nil {
			return nil // not a blob of ours
		}
		info, ierr := d.Info()
		if errors.Is(ierr, fs.ErrNotExist) {
			return nil // deleted under the walk
		}
		if ierr != nil {
			return ierr
		}
		return fn(*h, info.Size())
	})
}

// Snapshot hard-links every blob into dir (blobs are immutable once written;
// a rewrite replaces the file, never its content), copying where a link is
// refused (another filesystem), and answers how many it took. It makes only
// the shard directories that hold a blob: a directory cannot be linked, and
// the 65,536 empty ones of a store would cost 4 KB each in every snapshot.
func (f *fileBlobs) Snapshot(ctx context.Context, dir string) (int, error) {
	if err := ensureAbsent(dir); err != nil {
		return 0, err
	}
	if err := os.Mkdir(dir, 0o750); err != nil {
		return 0, err
	}
	made := map[string]bool{dir: true}
	n := 0
	err := filepath.WalkDir(f.root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if d.IsDir() || !strings.HasSuffix(d.Name(), blobExt) || strings.HasPrefix(d.Name(), tmpPrefix) {
			return nil
		}
		rel, rerr := filepath.Rel(f.root, path)
		if rerr != nil {
			return rerr
		}
		dst := filepath.Join(dir, rel)
		if parent := filepath.Dir(dst); !made[parent] {
			if err := os.MkdirAll(parent, 0o750); err != nil {
				return err
			}
			made[parent] = true
		}
		lerr := os.Link(path, dst)
		if lerr != nil && !errors.Is(lerr, fs.ErrNotExist) {
			lerr = copyFile(path, dst)
		}
		switch {
		case lerr == nil:
			n++
		case errors.Is(lerr, fs.ErrNotExist):
			// Gone under the walk: no deleter runs during a checkpoint
			// (the fence), so only a blob no index refers to.
		default:
			return lerr
		}
		return nil
	})
	return n, err
}

func (f *fileBlobs) SnapshotOne(_ context.Context, dir string, txid chainhash.Hash) (bool, error) {
	_, src := f.path(txid)
	rel, err := filepath.Rel(f.root, src)
	if err != nil {
		return false, err
	}
	dst := filepath.Join(dir, rel)
	if _, err := os.Lstat(dst); err == nil {
		return false, nil
	} else if !errors.Is(err, fs.ErrNotExist) {
		return false, err
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0o750); err != nil {
		return false, err
	}
	lerr := os.Link(src, dst)
	if lerr != nil && !errors.Is(lerr, fs.ErrNotExist) {
		lerr = copyFile(src, dst)
	}
	if lerr != nil {
		return false, lerr
	}
	return true, nil
}

// tmpPrefix names a blob being written, before its rename.
const tmpPrefix = ".tmp-"

// Temp visits the temporary files older than age (a write whose process
// died between create and rename leaves one; a live write's is
// milliseconds old), removing each unless dryRun.
func (f *fileBlobs) Temp(ctx context.Context, age time.Duration, dryRun bool, fn func(path string, size int64)) error {
	cut := time.Now().Add(-age)
	return filepath.WalkDir(f.root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil // removed under the walk
			}
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if d.IsDir() || !strings.HasPrefix(d.Name(), tmpPrefix) {
			return nil
		}
		info, ierr := d.Info()
		if ierr != nil {
			if errors.Is(ierr, fs.ErrNotExist) {
				return nil
			}
			return ierr
		}
		if info.ModTime().After(cut) {
			return nil
		}
		if !dryRun {
			if rerr := os.Remove(path); rerr != nil && !errors.Is(rerr, fs.ErrNotExist) {
				return rerr
			}
		}
		fn(path, info.Size())
		return nil
	})
}

func copyFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer func() { _ = in.Close() }()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o640)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		return err
	}
	return out.Close()
}

// tornDir holds the blob files set aside as torn (torn.go), outside the
// two-hex shard directories and under names no walk takes for a blob.
const tornDir = "torn"

// Quarantine moves txid's file to <root>/torn/<txid>.<unix ns>.torn and
// answers where; "" when there was no file.
func (f *fileBlobs) Quarantine(_ context.Context, txid chainhash.Hash) (string, error) {
	_, path := f.path(txid)
	dir := filepath.Join(f.root, tornDir)
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return "", err
	}
	dst := filepath.Join(dir, fmt.Sprintf("%s.%d.torn", txid.String(), time.Now().UnixNano()))
	err := os.Rename(path, dst)
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return dst, nil
}

func (f *fileBlobs) Close() error { return nil }

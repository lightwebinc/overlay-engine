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

	"github.com/bsv-blockchain/go-sdk/chainhash"
)

// fileBlobs keeps one file per transaction, <root>/ab/cd/<txid>.beef with
// the txid in display hex (what an operator searches for), written to a
// temporary name in the same directory and renamed into place, so a reader
// sees a whole blob or none. With fsync on, the file is synced before the
// rename (about 1.5 ms on a consumer NVMe); off, a process crash loses
// nothing (the page cache survives) and a power loss is bounded by the
// kernel's writeback window, recovered from the plane (R-j).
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
	tmp, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return err
	}
	name := tmp.Name()
	fail := func(err error) error {
		tmp.Close()
		os.Remove(name)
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
		os.Remove(name)
		return err
	}
	if err := os.Chmod(name, 0o640); err != nil {
		os.Remove(name)
		return err
	}
	if err := os.Rename(name, path); err != nil {
		os.Remove(name)
		return err
	}
	if f.fsync {
		if d, err := os.Open(dir); err == nil {
			_ = d.Sync()
			d.Close()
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
	return filepath.WalkDir(f.root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if d.IsDir() || !strings.HasSuffix(d.Name(), blobExt) || strings.HasPrefix(d.Name(), ".tmp-") {
			return nil
		}
		h, herr := chainhash.NewHashFromHex(strings.TrimSuffix(d.Name(), blobExt))
		if herr != nil {
			return nil // not a blob of ours
		}
		info, ierr := d.Info()
		if ierr != nil {
			return ierr
		}
		return fn(*h, info.Size())
	})
}

// Snapshot hard-links every blob into dir (blobs are immutable once written;
// a rewrite replaces the file, never its content), copying where a link is
// refused (another filesystem).
func (f *fileBlobs) Snapshot(ctx context.Context, dir string) error {
	if err := ensureAbsent(dir); err != nil {
		return err
	}
	return filepath.WalkDir(f.root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		rel, rerr := filepath.Rel(f.root, path)
		if rerr != nil {
			return rerr
		}
		dst := filepath.Join(dir, rel)
		if d.IsDir() {
			return os.MkdirAll(dst, 0o750)
		}
		if !strings.HasSuffix(d.Name(), blobExt) {
			return nil
		}
		if lerr := os.Link(path, dst); lerr == nil {
			return nil
		}
		return copyFile(path, dst)
	})
}

func copyFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o640)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		out.Close()
		return err
	}
	return out.Close()
}

func (f *fileBlobs) Close() error { return nil }

// Copyright 2024-2026 Aerospike, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package streamers

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"syscall"

	"github.com/aerospike/backup-go/errclass"
)

// NewLocal creates a streamer over the backup identified by backupID in a
// directory holding backups, laid out the way an object storage would be. A
// backup written under a path below root is located with WithPath.
//
// Nothing outside root is read: a symbolic link in the backup that leads out of
// root fails the run with an errclass.ErrStorage error saying the path escapes
// from its parent, as a storage refusing to serve it does. root itself may be a
// link, and so may anything that stays below it.
func NewLocal(root, backupID string, opts ...Option) (*Streamer, error) {
	if root == "" {
		return nil, fmt.Errorf("%w: root directory must not be empty", errclass.ErrInvalidConfig)
	}

	return newStreamer(&localStore{root: filepath.Clean(root)}, backupID, opts...)
}

// localStore reads a backup out of a directory tree. Paths are the same slash
// separated, root relative paths an object storage uses, and are turned into
// file paths relative to the root on the way in. Every file is reached through
// an os.Root of the root directory, so a symbolic link in the tree that leads
// out of it is refused rather than followed; the root directory itself may be
// one.
type localStore struct {
	// root is the directory holding the backup directories.
	root string
	// limit bounds the directory reads and opens running at once, or is nil
	// for none. A slot is held for the read alone, never while a caller is
	// handed what it read.
	limit *limiter
}

// dirBatchSize is the number of entries a directory is read at a time when
// the order of its entries does not matter, which bounds what a directory of
// any size costs in memory.
const dirBatchSize = 1024

// limited returns the directory, reading no more directories and opening no
// more files at once than limit lets it.
func (l *localStore) limited(limit *limiter) store {
	return &localStore{root: l.root, limit: limit}
}

// listLevel walks one directory, without descending into the directories it
// holds.
func (l *localStore) listLevel(ctx context.Context, dir string, fn func(levelEntry) error) error {
	rel, err := l.resolve(dir)
	if err != nil {
		return err
	}

	entries, err := l.readDir(ctx, rel)

	switch {
	case errors.Is(err, fs.ErrNotExist):
		// A directory a backup does not have simply holds nothing, which is
		// what an object storage would say about a prefix nothing is under.
		return nil
	case err != nil:
		return fmt.Errorf("%w: read directory %s: %w", errclass.ErrStorage, dir, err)
	}

	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}

		level := levelEntry{Name: entry.Name(), IsDir: entry.IsDir()}

		if !level.IsDir {
			info, err := entry.Info()
			if err != nil {
				return fmt.Errorf("%w: stat %s: %w", errclass.ErrStorage, path.Join(dir, entry.Name()), err)
			}

			level.file = file{Path: path.Join(dir, entry.Name()), Size: info.Size()}
		}

		if err := fn(level); err != nil {
			return stopped(err)
		}
	}

	return nil
}

// listFiles walks everything below dir, handing over one file at a time, in
// the lexical order of their paths when sorted is set.
func (l *localStore) listFiles(ctx context.Context, dir string, sorted bool, fn func(file) error) error {
	return l.walk(ctx, dir, sorted, func(p string, entry fs.DirEntry) error {
		info, err := entry.Info()
		if err != nil {
			return fmt.Errorf("%w: stat %s: %w", errclass.ErrStorage, p, err)
		}

		return fn(file{Path: p, Size: info.Size()})
	})
}

// listPaths walks everything below dir, handing over one path at a time in the
// order the directories hold them.
//
// Unlike listFiles it reads nothing about a file but its name, and it reads a
// directory a batch of entries at a time, so a directory holding all the
// segments of a node costs neither a stat per segment nor the whole of its
// listing in memory.
func (l *localStore) listPaths(ctx context.Context, dir string, fn func(string) error) error {
	return l.walk(ctx, dir, false, func(p string, _ fs.DirEntry) error {
		return fn(p)
	})
}

// walk hands over dir, when it is a file, or every file below it, by its
// storage path and with its entry. A directory is read whole and sorted when
// sorted is set, and a batch at a time otherwise.
//
// It walks the tree itself rather than through filepath.WalkDir, so that a slot
// of the limit is held while a directory is read and not while its files are
// handed over, and it builds the storage path of a file as it goes rather than
// out of its file path.
func (l *localStore) walk(ctx context.Context, dir string, sorted bool,
	fn func(p string, entry fs.DirEntry) error,
) error {
	rel, err := l.resolve(dir)
	if err != nil {
		return err
	}

	w := walker{local: l, sorted: sorted, fn: fn}

	err = w.root(ctx, rel, dir)
	if errors.Is(err, errStopListing) {
		return nil
	}

	if err != nil {
		return fmt.Errorf("%w: walk %s: %w", errclass.ErrStorage, dir, err)
	}

	return nil
}

// walker walks a directory tree of a localStore, handing every file over to
// fn by its storage path.
type walker struct {
	local *localStore
	// sorted reads a directory whole and sorted, rather than a batch at a
	// time.
	sorted bool
	fn     func(p string, entry fs.DirEntry) error
}

// root hands over the file at rel, a path relative to the root directory
// whose storage path is p, or every file below it. A root that does not exist holds nothing.
func (w *walker) root(ctx context.Context, rel, p string) error {
	info, err := w.local.lstat(rel)

	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil
	case err != nil:
		return err
	case !info.IsDir():
		return w.fn(p, fs.FileInfoToDirEntry(info))
	}

	return w.dir(ctx, rel, p)
}

// dir hands over every file below the directory at rel, whose storage path
// is p. A directory that went missing by the time the walk got to it holds
// nothing, and the directories next to it are walked all the same.
func (w *walker) dir(ctx context.Context, rel, p string) error {
	if w.sorted {
		entries, err := w.local.readDir(ctx, rel)

		switch {
		case errors.Is(err, fs.ErrNotExist):
			return nil
		case err != nil:
			return err
		}

		return w.entries(ctx, rel, p, entries)
	}

	d, err := w.local.openDir(ctx, rel)

	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil
	case err != nil:
		return err
	}

	defer d.Close()

	for {
		entries, readErr := w.local.readDirBatch(ctx, d)

		if err := w.entries(ctx, rel, p, entries); err != nil {
			return err
		}

		switch {
		case errors.Is(readErr, io.EOF):
			return nil
		case readErr != nil:
			return readErr
		}
	}
}

// entries hands over the files among entries, the entries of the directory at
// rel whose storage path is p, and walks the directories among them.
func (w *walker) entries(ctx context.Context, rel, p string, entries []fs.DirEntry) error {
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}

		childRel := filepath.Join(rel, entry.Name())
		childPath := path.Join(p, entry.Name())

		var err error
		if entry.IsDir() {
			err = w.dir(ctx, childRel, childPath)
		} else {
			err = w.fn(childPath, entry)
		}

		if err != nil {
			return err
		}
	}

	return nil
}

// readDir reads one directory whole, sorted by name, holding a slot of the
// limit while it does.
func (l *localStore) readDir(ctx context.Context, dir string) ([]fs.DirEntry, error) {
	// One slot covers the directory from its opening to its closing, so the
	// limit bounds the directories open at once too.
	if err := l.limit.acquire(ctx); err != nil {
		return nil, err
	}
	defer l.limit.release()

	d, err := l.openFile(dir)
	if err != nil {
		return nil, err
	}
	defer d.Close()

	entries, err := d.ReadDir(-1)
	if err != nil {
		return nil, err
	}

	slices.SortFunc(entries, func(a, b fs.DirEntry) int { return strings.Compare(a.Name(), b.Name()) })

	return entries, nil
}

// openDir opens a directory, holding a slot of the limit while it does.
func (l *localStore) openDir(ctx context.Context, dir string) (*os.File, error) {
	if err := l.limit.acquire(ctx); err != nil {
		return nil, err
	}
	defer l.limit.release()

	return l.openFile(dir)
}

// openFile opens the file at name, relative to the root directory, through
// an os.Root of it. The file stays open once the root is closed.
func (l *localStore) openFile(name string) (*os.File, error) {
	root, err := os.OpenRoot(l.root)
	if err != nil {
		return nil, err
	}
	defer root.Close()

	return root.Open(name)
}

// lstat describes the file at name, relative to the root directory, without
// following it when it is a symbolic link.
func (l *localStore) lstat(name string) (fs.FileInfo, error) {
	root, err := os.OpenRoot(l.root)
	if err != nil {
		return nil, err
	}
	defer root.Close()

	return root.Lstat(name)
}

// readDirBatch reads the next batch of entries of a directory, holding a slot
// of the limit while it does.
func (l *localStore) readDirBatch(ctx context.Context, d *os.File) ([]fs.DirEntry, error) {
	if err := l.limit.acquire(ctx); err != nil {
		return nil, err
	}
	defer l.limit.release()

	return d.ReadDir(dirBatchSize)
}

// open reads one file of the backup.
func (l *localStore) open(ctx context.Context, storagePath string) (io.ReadCloser, error) {
	rel, err := l.resolve(storagePath)
	if err != nil {
		return nil, err
	}

	if err := l.limit.acquire(ctx); err != nil {
		return nil, err
	}

	f, err := l.openFile(rel)

	l.limit.release()

	switch {
	// A path longer than the system takes names no file, as a key longer than
	// a bucket takes names no object.
	case errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENAMETOOLONG):
		return nil, fmt.Errorf("%w: %s", ErrSegmentMissing, storagePath)
	case err != nil:
		return nil, fmt.Errorf("%w: open %s: %w", errclass.ErrStorage, storagePath, err)
	}

	// A directory is not an object of a bucket either.
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()

		return nil, fmt.Errorf("%w: stat %s: %w", errclass.ErrStorage, storagePath, err)
	}

	if !info.Mode().IsRegular() {
		_ = f.Close()

		return nil, fmt.Errorf("%w: %s", ErrSegmentMissing, storagePath)
	}

	return newStorageBody(f, storagePath, info.Size()), nil
}

// resolve turns a storage path into a file path relative to the root
// directory, refusing one that would leave it.
func (l *localStore) resolve(storagePath string) (string, error) {
	local := filepath.FromSlash(storagePath)
	if !filepath.IsLocal(local) {
		return "", fmt.Errorf("%w: path %q is outside the root directory", errclass.ErrInvalidConfig, storagePath)
	}

	return local, nil
}

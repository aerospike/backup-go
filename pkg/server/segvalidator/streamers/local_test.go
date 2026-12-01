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
	"os"
	"path"
	"path/filepath"
	"strings"
	"testing"

	"github.com/aerospike/backup-go/errclass"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	// fileBody is what a file a test writes holds; only its presence matters.
	fileBody     = "x"
	msgPathsSeen = "paths seen"
	notADir      = "notadir"
	// testListedDir is the directory the listing tests list.
	testListedDir = "d"
)

var errCallerFailed = errors.New("caller failed")

func TestNewLocalValidation(t *testing.T) {
	t.Parallel()

	_, err := NewLocal("", testBackupID)
	require.Error(t, err, "NewLocal() with no root succeeded")

	_, err = NewLocal(t.TempDir(), "")
	require.Error(t, err, "NewLocal() with no backup id succeeded")

	s, err := NewLocal(t.TempDir(), testBackupID)
	require.NoError(t, err)

	assert.Equal(t, testBackupID, s.BackupID())
}

func TestLocalStore_MissingDirectoryHoldsNothing(t *testing.T) {
	t.Parallel()

	st := &localStore{root: t.TempDir()}

	dirs, err := listDirs(t.Context(), st, "no/such/directory")
	require.NoError(t, err)

	assert.Empty(t, dirs)

	seen := 0

	err = st.listFiles(t.Context(), "no/such/directory", true, func(file) error {
		seen++

		return nil
	})
	require.NoError(t, err)

	assert.Zero(t, seen, "listFiles() saw files, want none")
}

func TestLocalStore_ListFilesStops(t *testing.T) {
	t.Parallel()

	b := newTestBackupTree(t, 4, 4, 0, 0)
	root := t.TempDir()
	writeBackup(t, root, b)

	st := &localStore{root: root}
	seen := 0

	err := st.listFiles(t.Context(), testBackupID, true, func(file) error {
		seen++

		return errStopListing
	})
	require.NoError(t, err)

	assert.Equal(t, 1, seen, "files seen after stopping the listing")
}

func TestLocalStore_RefusesToLeaveTheRoot(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	outside := filepath.Join(filepath.Dir(root), "outside.seg")

	require.NoError(t, os.WriteFile(outside, []byte("secret"), 0o600))

	st := &localStore{root: root}

	// A manifest naming a segment outside the backup must not make a validator
	// read it, whatever it points at.
	for _, p := range []string{"../outside.seg", "/etc/passwd"} {
		_, err := st.open(t.Context(), p)
		if assert.Error(t, err, "open(%q) succeeded, want it refused", p) {
			assert.NotErrorIs(t, err, ErrSegmentMissing,
				"open(%q) reported a missing segment, want the path refused", p)
		}
	}
}

func TestLocalStore_MissingFile(t *testing.T) {
	t.Parallel()

	st := &localStore{root: t.TempDir()}

	_, err := st.open(t.Context(), path.Join(testBackupID, "no-such-segment.seg"))
	require.ErrorIs(t, err, ErrSegmentMissing)
}

// writeBackup materializes a backup into a directory.
func writeBackup(t *testing.T, root string, b *testBackup) {
	t.Helper()

	for p, body := range b.files {
		full := filepath.Join(root, filepath.FromSlash(p))

		require.NoError(t, os.MkdirAll(filepath.Dir(full), 0o750), "create directory")
		require.NoError(t, os.WriteFile(full, body, 0o600), "write file")
	}
}

func TestLocalStore_PathOutsideTheRoot(t *testing.T) {
	t.Parallel()

	st := &localStore{root: t.TempDir()}

	// A backup lives under the root directory, and nothing that would leave
	// it is read, listed or resolved.
	outside := "../elsewhere"

	require.Error(t, st.listLevel(t.Context(), outside, func(levelEntry) error { return nil }),
		"listLevel() outside the root succeeded")

	require.Error(t, st.listFiles(t.Context(), outside, true, func(file) error { return nil }),
		"listFiles() outside the root succeeded")

	_, err := st.open(t.Context(), outside)
	assert.Error(t, err, "open() outside the root succeeded")
}

func TestLocalStore_DirectoryThatIsAFile(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(root, notADir), []byte(fileBody), 0o600))

	st := &localStore{root: root}

	// A path that exists but is not a directory is a failure of the storage,
	// unlike a directory that is simply not there.
	require.ErrorIs(t, st.listLevel(t.Context(), notADir, func(levelEntry) error { return nil }),
		errclass.ErrStorage, "listLevel() of a file")

	// The same goes for walking or reading through it.
	const throughAFile = notADir + "/below"

	require.ErrorIs(t, st.listFiles(t.Context(), throughAFile, true, func(file) error { return nil }),
		errclass.ErrStorage, "listFiles() through a file")

	_, err := st.open(t.Context(), throughAFile)
	require.ErrorIs(t, err, errclass.ErrStorage, "open() through a file")
	assert.NotErrorIs(t, err, ErrSegmentMissing, "want a failure and not a missing segment")
}

func TestLocalStore_ListingStopsOnTheCaller(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	writeBackup(t, root, newTestBackupTree(t, 2, 2, 0, 0))

	st := &localStore{root: root}
	dir := path.Join(testBackupID, namespacesDir, testNS, string(QueryStream), dataDir)

	seen := 0

	// A caller that has seen enough ends the listing without failing it.
	err := st.listLevel(t.Context(), dir, func(levelEntry) error {
		seen++

		return errStopListing
	})
	require.NoError(t, err, "want the listing to stop without failing")

	assert.Equal(t, 1, seen, "listLevel() handed over more entries after the first one stopped it")

	// A caller that fails is a failure of the listing.
	errCaller := errCallerFailed

	err = st.listLevel(t.Context(), dir, func(levelEntry) error {
		return errCaller
	})
	require.ErrorIs(t, err, errCaller, "listLevel() want the failure of the caller")

	err = st.listFiles(t.Context(), dir, true, func(file) error {
		return errCaller
	})
	assert.ErrorIs(t, err, errCaller, "listFiles() want the failure of the caller")
}

// Both ways of listing a local directory walk it alike: a root that is a file
// is the one file, a missing directory holds nothing, a caller stops or fails
// the walk from any depth, and a canceled run ends it.
func TestLocalStore_Walks(t *testing.T) {
	t.Parallel()

	const (
		treeDir   = "tree"
		fileRoot  = "file.seg"
		deepFile  = "tree/b/d/e.seg"
		innerPart = "/b/"
	)

	root := t.TempDir()
	tree := []string{"tree/a.seg", "tree/b/c.seg", deepFile, "tree/f.seg"}

	for _, p := range append([]string{fileRoot}, tree...) {
		full := filepath.Join(root, filepath.FromSlash(p))
		require.NoError(t, os.MkdirAll(filepath.Dir(full), 0o750))
		require.NoError(t, os.WriteFile(full, []byte(fileBody), 0o600))
	}

	errCaller := errCallerFailed

	canceled, cancel := context.WithCancel(t.Context())
	cancel()

	kinds := []struct {
		name string
		list func(ctx context.Context, st *localStore, dir string, fn func(string) error) error
	}{
		{name: "listFiles", list: func(ctx context.Context, st *localStore, dir string, fn func(string) error) error {
			return st.listFiles(ctx, dir, true, func(f file) error { return fn(f.Path) })
		}},
		{name: "listPaths", list: func(ctx context.Context, st *localStore, dir string, fn func(string) error) error {
			return st.listPaths(ctx, dir, fn)
		}},
	}

	tests := []struct {
		name string
		dir  string
		ctx  context.Context
		// stop is what the caller answers a path with.
		stop    func(p string) error
		want    []string
		wantLen int
		wantErr error
	}{
		{name: "file root", dir: fileRoot, want: []string{fileRoot}, wantLen: 1},
		{name: "nested tree", dir: treeDir, want: tree, wantLen: len(tree)},
		{name: "missing directory", dir: "nosuch"},
		{
			name: "stopped from a nested directory",
			dir:  treeDir,
			stop: func(p string) error {
				if p == deepFile {
					return errStopListing
				}

				return nil
			},
			want: []string{deepFile},
		},
		{
			name: "failed from a nested directory",
			dir:  treeDir,
			stop: func(p string) error {
				if strings.Contains(p, innerPart) {
					return errCaller
				}

				return nil
			},
			wantErr: errCaller,
		},
		{name: "canceled", dir: treeDir, ctx: canceled, wantErr: context.Canceled},
	}

	for _, kind := range kinds {
		for _, tt := range tests {
			t.Run(kind.name+"/"+tt.name, func(t *testing.T) {
				t.Parallel()

				ctx := tt.ctx
				if ctx == nil {
					ctx = t.Context()
				}

				var seen []string

				err := kind.list(ctx, &localStore{root: root}, tt.dir, func(p string) error {
					seen = append(seen, p)

					if tt.stop != nil {
						return tt.stop(p)
					}

					return nil
				})
				if tt.wantErr != nil {
					require.ErrorIs(t, err, tt.wantErr)

					return
				}

				require.NoError(t, err)

				// A walk stopped by its caller hands over nothing after the
				// path it was stopped on.
				if tt.stop != nil {
					require.NotEmpty(t, seen, msgPathsSeen)
					assert.Equal(t, tt.want[0], seen[len(seen)-1], "last path seen")

					return
				}

				assert.ElementsMatch(t, tt.want, seen, msgPathsSeen)
				assert.Len(t, seen, tt.wantLen, msgPathsSeen)
			})
		}
	}
}

// listFiles hands the files over in the lexical order of their paths, which
// is what makes a seeded sample drawn from a directory repeatable.
func TestLocalStore_ListFilesIsLexical(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	want := []string{"d/a.seg", "d/b/c.seg", "d/b/d.seg", "d/e.seg"}

	for _, p := range want {
		full := filepath.Join(root, filepath.FromSlash(p))
		require.NoError(t, os.MkdirAll(filepath.Dir(full), 0o750))
		require.NoError(t, os.WriteFile(full, []byte(fileBody), 0o600))
	}

	var seen []string

	err := (&localStore{root: root}).listFiles(t.Context(), testListedDir, true, func(f file) error {
		seen = append(seen, f.Path)

		return nil
	})
	require.NoError(t, err)

	assert.Equal(t, want, seen)
}

// A listing in no particular order hands over every file of a directory read
// a batch at a time, with its size, once.
func TestLocalStore_ListFilesUnsorted(t *testing.T) {
	t.Parallel()

	const files = 2*dirBatchSize + 1

	root := t.TempDir()
	dir := filepath.Join(root, testListedDir)
	require.NoError(t, os.MkdirAll(dir, 0o750))

	want := make([]string, 0, files)

	for i := range files {
		name := fmt.Sprintf("%05d.seg", i)
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(fileBody), 0o600))

		want = append(want, testListedDir+"/"+name)
	}

	var seen []string

	err := (&localStore{root: root}).listFiles(t.Context(), testListedDir, false, func(f file) error {
		assert.EqualValues(t, len(fileBody), f.Size, "size of %q", f.Path)

		seen = append(seen, f.Path)

		return nil
	})
	require.NoError(t, err)

	assert.ElementsMatch(t, want, seen)
}

// A symbolic link in the tree is followed only as long as it stays in the root
// directory: one leading out of it is the storage failing to serve what is
// asked of it, rather than a way out. The root directory itself may be a link.
func TestLocalStore_SymbolicLinks(t *testing.T) {
	t.Parallel()

	const (
		inside      = "bk/data/in.seg"
		linkInside  = "bk/data/link-in.seg"
		linkOutside = "bk/data/link-out.seg"
		dirOutside  = "bk/elsewhere"
		secret      = "secret.seg"
	)

	outside := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(outside, secret), []byte(fileBody), 0o600))

	realRoot := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(realRoot, "bk", "data"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(realRoot, filepath.FromSlash(inside)), []byte(fileBody), 0o600))
	require.NoError(t, os.Symlink("in.seg", filepath.Join(realRoot, filepath.FromSlash(linkInside))))
	require.NoError(t, os.Symlink(filepath.Join(outside, secret),
		filepath.Join(realRoot, filepath.FromSlash(linkOutside))))
	require.NoError(t, os.Symlink(outside, filepath.Join(realRoot, filepath.FromSlash(dirOutside))))

	// The store is given a link to the root directory.
	root := filepath.Join(t.TempDir(), "root")
	require.NoError(t, os.Symlink(realRoot, root))

	st := &localStore{root: root}

	for _, name := range []string{inside, linkInside} {
		body, err := st.open(t.Context(), name)
		require.NoError(t, err, "open(%q)", name)
		require.NoError(t, body.Close())
	}

	_, err := st.open(t.Context(), linkOutside)
	require.ErrorIs(t, err, errclass.ErrStorage, "open() of a link out of the root")

	_, err = st.open(t.Context(), dirOutside+"/"+secret)
	require.ErrorIs(t, err, errclass.ErrStorage, "open() through a directory linked out of the root")

	require.ErrorIs(t, st.listLevel(t.Context(), dirOutside, func(levelEntry) error { return nil }),
		errclass.ErrStorage, "listLevel() of a directory linked out of the root")

	// A link is handed over as what it is, never walked into.
	var listed []string

	err = st.listFiles(t.Context(), dirOutside, true, func(f file) error {
		listed = append(listed, f.Path)

		return nil
	})
	require.NoError(t, err, "listFiles() of a directory linked out of the root")
	assert.Equal(t, []string{dirOutside}, listed, "listFiles() of a directory linked out of the root")
}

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
	"log/slog"
	"path"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/aerospike/backup-go/errclass"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// errStorage is what a storage that stopped answering reports.
var errStorage = errors.New("storage is unreachable")

// faultyStore makes a storage fail one of the operations a run makes of it,
// which is how a test proves that a storage that stops answering ends the run
// instead of quietly shortening it.
type faultyStore struct {
	store
	failLevel func(dir string) error
	failFiles func(dir string) error
	failOpen  func(storagePath string) error
}

// limitStore returns st sharing limit, when it can.
func limitStore(st store, limit *limiter) store {
	if ls, ok := st.(limitable); ok {
		return ls.limited(limit)
	}

	return st
}

// limited keeps the faults over the inner store sharing the limit, as a store
// wrapping another one has to for the limit to hold.
func (f *faultyStore) limited(limit *limiter) store {
	faulty := *f
	faulty.store = limitStore(f.store, limit)

	return &faulty
}

func (f *faultyStore) listLevel(ctx context.Context, dir string, fn func(levelEntry) error) error {
	if f.failLevel != nil {
		if err := f.failLevel(dir); err != nil {
			return err
		}
	}

	return f.store.listLevel(ctx, dir, fn)
}

func (f *faultyStore) listFiles(ctx context.Context, dir string, fn func(file) error) error {
	if f.failFiles != nil {
		if err := f.failFiles(dir); err != nil {
			return err
		}
	}

	return f.store.listFiles(ctx, dir, fn)
}

func (f *faultyStore) listPaths(ctx context.Context, dir string, fn func(string) error) error {
	if f.failFiles != nil {
		if err := f.failFiles(dir); err != nil {
			return err
		}
	}

	return f.store.listPaths(ctx, dir, fn)
}

func (f *faultyStore) open(ctx context.Context, storagePath string) (io.ReadCloser, error) {
	if f.failOpen != nil {
		if err := f.failOpen(storagePath); err != nil {
			return nil, err
		}
	}

	return f.store.open(ctx, storagePath)
}

// failingOn fails every operation whose path contains match.
func failingOn(match string) func(string) error {
	return func(p string) error {
		if strings.Contains(p, match) {
			return errStorage
		}

		return nil
	}
}

// once lets fail fail the first operation it fails, and the next ones through.
func once(fail func(string) error) func(string) error {
	var failed atomic.Bool

	return func(p string) error {
		if err := fail(p); err != nil && failed.CompareAndSwap(false, true) {
			return err
		}

		return nil
	}
}

// newFaultyStreamer creates a streamer over a local copy of a backup whose
// storage the caller has made fail.
func newFaultyStreamer(t *testing.T, b *testBackup, fault func(*faultyStore)) *Streamer {
	t.Helper()

	root := t.TempDir()
	writeBackup(t, root, b)

	st := &faultyStore{store: &localStore{root: root}}
	fault(st)

	return newTestStreamer(t, st)
}

// drain runs a streaming call and returns what it failed with, reading the
// segments it produced so that it is never blocked on the channel.
func drain(run func(chan<- Segment) error) error {
	out := make(chan Segment, 16)
	done := make(chan error, 1)

	go func() { done <- run(out) }()

	for range out {
	}

	return <-done
}

func TestStreamerOptions(t *testing.T) {
	t.Parallel()

	const (
		concurrency = 3
		scanLimit   = 7
		seed        = uint64(0x5eed)
	)

	logger := slog.New(slog.DiscardHandler)

	s, err := newStreamer(&localStore{root: t.TempDir()}, testBackupID,
		WithLogger(logger), WithConcurrency(concurrency), WithScanLimit(scanLimit), WithSeed(seed))
	require.NoError(t, err)

	assert.Same(t, logger, s.logger, "WithLogger() did not set the logger")
	assert.Equal(t, concurrency, s.options.concurrency)
	assert.Equal(t, scanLimit, s.options.scanLimit)
	assert.Equal(t, seed, s.options.seed)
}

func TestWithPath(t *testing.T) {
	t.Parallel()

	const (
		prefix       = "backups/daily"
		prefixedDir  = prefix + "/" + testBackupID
		nestedPrefix = "a/b/c"
	)

	tests := []struct {
		name       string
		givePrefix string
		giveID     string
		wantPrefix string
		wantDir    string
		wantErr    bool
	}{
		{name: "no path", giveID: testBackupID, wantDir: testBackupID},
		{name: "path", givePrefix: prefix, giveID: testBackupID, wantPrefix: prefix, wantDir: prefixedDir},
		{
			name:       "nested path",
			givePrefix: nestedPrefix,
			giveID:     testBackupID,
			wantPrefix: nestedPrefix,
			wantDir:    nestedPrefix + "/" + testBackupID,
		},
		{
			name:       "surrounding slashes",
			givePrefix: "/" + prefix + "/",
			giveID:     testBackupID,
			wantPrefix: prefix,
			wantDir:    prefixedDir,
		},
		{
			name:       "unclean path",
			givePrefix: "backups//./daily/",
			giveID:     testBackupID,
			wantPrefix: prefix,
			wantDir:    prefixedDir,
		},
		{name: "root only", givePrefix: "/", giveID: testBackupID, wantDir: testBackupID},
		{name: "current directory", givePrefix: "./", giveID: testBackupID, wantDir: testBackupID},
		{name: "path leaving the storage", givePrefix: "../backups", giveID: testBackupID, wantErr: true},
		{name: "path leaving through a subdirectory", givePrefix: "a/../..", giveID: testBackupID, wantErr: true},
		{name: "empty backup id", giveID: "", wantErr: true},
		{name: "backup id holding a path", giveID: prefixedDir, wantErr: true},
		{name: "backup id of the current directory", giveID: ".", wantErr: true},
		{name: "backup id of the parent directory", giveID: "..", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			s, err := newStreamer(&localStore{root: t.TempDir()}, tt.giveID, WithPath(tt.givePrefix))
			if tt.wantErr {
				require.ErrorIs(t, err, errclass.ErrInvalidConfig)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantPrefix, s.prefix)
			assert.Equal(t, tt.wantDir, s.dir)
			assert.Equal(t, tt.giveID, s.BackupID())
		})
	}
}

func TestStreamerOptions_OutOfRangeAreIgnored(t *testing.T) {
	t.Parallel()

	s, err := newStreamer(&localStore{root: t.TempDir()}, testBackupID,
		WithLogger(nil), WithConcurrency(0), WithScanLimit(-1))
	require.NoError(t, err)

	assert.NotNil(t, s.logger, "WithLogger(nil) cleared the logger, want the default kept")
	assert.Equal(t, defaultConcurrency, s.options.concurrency, "want the default concurrency kept")
	assert.Equal(t, defaultScanLimit, s.options.scanLimit, "want the default scan limit kept")
}

func TestStopped(t *testing.T) {
	t.Parallel()

	tests := []struct {
		err     error
		wantErr error
		name    string
	}{
		{name: "nothing went wrong", err: nil, wantErr: nil},
		{name: "the caller has seen enough", err: errStopListing, wantErr: nil},
		{
			name:    "the caller has seen enough, wrapped",
			err:     fmt.Errorf("partition: %w", errStopListing),
			wantErr: nil,
		},
		{name: "the listing failed", err: errStorage, wantErr: errStorage},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := stopped(tt.err)

			if tt.wantErr == nil {
				require.NoError(t, got)

				return
			}

			require.ErrorIs(t, got, tt.wantErr)
		})
	}
}

// The listings that discover the shape of a backup come before anything else,
// and a storage that will not answer them says nothing about the backup, so a
// run fails rather than reporting an empty one.
func TestStreaming_ShapeOfTheBackupCannotBeListed(t *testing.T) {
	t.Parallel()

	b := newTestBackupTree(t, 2, 2, 1, 2)

	tests := []struct {
		name string
		dir  string
	}{
		{name: "the namespaces", dir: path.Join(testBackupID, namespacesDir)},
		{
			name: "the streams of a namespace",
			dir:  path.Join(testBackupID, namespacesDir, testNS, string(QueryStream)),
		},
		{
			name: "the data of a unit",
			dir:  path.Join(testBackupID, namespacesDir, testNS, string(QueryStream), dataDir),
		},
		{
			name: "the nodes of a change stream",
			dir: path.Join(testBackupID, namespacesDir, testNS, string(ChangeStream),
				fmt.Sprintf("BB951D8A16DC7%02X", 0)),
		},
		{
			name: "the data of a node of a change stream",
			dir: path.Join(testBackupID, namespacesDir, testNS, string(ChangeStream),
				fmt.Sprintf("BB951D8A16DC7%02X", 0), dataDir),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			for _, name := range []string{"all", "sample"} {
				t.Run(name, func(t *testing.T) {
					t.Parallel()

					s := newFaultyStreamer(t, b, func(st *faultyStore) {
						st.failLevel = func(dir string) error {
							if dir == tt.dir {
								return errStorage
							}

							return nil
						}
					})

					err := drain(func(out chan<- Segment) error {
						if name == "all" {
							return s.StreamAll(t.Context(), out, Handlers{})
						}

						return s.StreamSample(t.Context(), 4, out, Handlers{})
					})

					require.ErrorIs(t, err, errStorage, "want the storage failure")
				})
			}
		})
	}
}

func TestStreamAll_ListingTheManifestsFails(t *testing.T) {
	t.Parallel()

	b := newTestBackupTree(t, 2, 2, 0, 0)

	s := newFaultyStreamer(t, b, func(st *faultyStore) {
		st.failFiles = failingOn(manifestDir)
	})

	err := drain(func(out chan<- Segment) error { return s.StreamAll(t.Context(), out, Handlers{}) })
	require.ErrorIs(t, err, errStorage, "want the storage failure")
}

func TestStreamSample_ListingTheManifestsFails(t *testing.T) {
	t.Parallel()

	b := newTestBackupTree(t, 2, 2, 0, 0)

	s := newFaultyStreamer(t, b, func(st *faultyStore) {
		st.failFiles = failingOn(manifestDir)
	})

	err := drain(func(out chan<- Segment) error { return s.StreamSample(t.Context(), 4, out, Handlers{}) })
	require.ErrorIs(t, err, errStorage, "want the storage failure")
}

// A manifest that cannot be parsed is reported and stepped over; a storage
// that will not hand one over at all is a different thing, and ends the run.
func TestStreaming_DownloadingAManifestFails(t *testing.T) {
	t.Parallel()

	b := newTestBackupTree(t, 2, 2, 0, 0)

	for _, name := range []string{"all", "sample"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			s := newFaultyStreamer(t, b, func(st *faultyStore) {
				st.failOpen = failingOn(manifestDir)
			})

			err := drain(func(out chan<- Segment) error {
				if name == "all" {
					return s.StreamAll(t.Context(), out, Handlers{})
				}

				return s.StreamSample(t.Context(), 4, out, Handlers{})
			})

			require.ErrorIs(t, err, errStorage, "want the storage failure")
		})
	}
}

// A stream whose manifests are gone is read from its data directories, and a
// storage that will not list those has nothing left to offer.
func TestStreaming_ListingAPartitionOfAStreamWithoutManifestsFails(t *testing.T) {
	t.Parallel()

	b := newTestBackupTree(t, 2, 2, 0, 0)
	for p := range 2 {
		b.remove(b.manifestPath(p))
	}

	for _, name := range []string{"all", "sample"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			s := newFaultyStreamer(t, b, func(st *faultyStore) {
				st.failFiles = failingOn(dataDir)
			})

			err := drain(func(out chan<- Segment) error {
				if name == "all" {
					return s.StreamAll(t.Context(), out, Handlers{})
				}

				return s.StreamSample(t.Context(), 4, out, Handlers{})
			})

			require.ErrorIs(t, err, errStorage, "want the storage failure")
		})
	}
}

func TestStreamAll_CountingASegmentDirectoryFails(t *testing.T) {
	t.Parallel()

	b := newTestBackupTree(t, 2, 2, 0, 0)

	// The manifests are read, and the data directories are then listed to find
	// what they hold beyond them.
	s := newFaultyStreamer(t, b, func(st *faultyStore) {
		st.failFiles = failingOn(path.Join(dataDir, "p1"))
	})

	err := drain(func(out chan<- Segment) error { return s.StreamAll(t.Context(), out, Handlers{}) })
	require.ErrorIs(t, err, errStorage, "want the storage failure")
}

// A directory holding more segments than its manifests recorded is reconciled
// by reading those manifests again. When a manifest turns out broken on that
// read, nothing can be said about the directory, and saying nothing is better
// than calling every segment in it unrecorded. When the storage fails to serve
// it, the backup cannot be read, which ends the run.
func TestStreamAll_ManifestThatCannotBeReadAgain(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// giveErr is what reading the manifest again fails with.
		giveErr error
		// wantErr is what the run fails with, nil for a run that leaves the
		// directory alone.
		wantErr error
	}{
		{name: "manifest broken since", giveErr: ErrManifestUnusable},
		{name: "storage failing", giveErr: errStorage, wantErr: errStorage},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := newTestBackupTree(t, 1, 2, 0, 0)
			extra := path.Join(testBackupID, namespacesDir, testNS, string(QueryStream), dataDir, "p0", "extra.seg")
			b.put(extra, segmentBody(32))

			var opened atomic.Int64

			s := newFaultyStreamer(t, b, func(st *faultyStore) {
				st.failOpen = func(storagePath string) error {
					// The first read is the one that streams the manifest; the
					// second is the one that reconciles the directory it
					// recorded.
					if isManifest(storagePath) && path.Base(storagePath) != metadataFile && opened.Add(1) > 1 {
						return tt.giveErr
					}

					return nil
				}
			})

			out := make(chan Segment, 16)
			done := make(chan error, 1)

			go func() { done <- s.StreamAll(t.Context(), out, Handlers{}) }()

			for seg := range out {
				assert.False(t, seg.Unrecorded, "segment %q was called unrecorded, want a directory whose "+
					"manifests cannot be read again to be left alone", seg.Path)
			}

			err := <-done
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr, "a storage failing to serve a manifest again ends the run")

				return
			}

			require.NoError(t, err)
			assert.Zero(t, s.Stats().Unrecorded, "stats unrecorded")
		})
	}
}

// Only the files a backup is made of are streamed. A directory of a backup can
// hold anything else, and none of it must reach a validator as backup data.
func TestStreaming_StrayFilesAreNotStreamed(t *testing.T) {
	t.Parallel()

	root := path.Join(testBackupID, namespacesDir, testNS, string(QueryStream))

	b := newTestBackupTree(t, 2, 2, 0, 0)
	// A stray file next to the manifests, and one next to the segments of a
	// stream whose manifests are gone.
	b.put(path.Join(root, manifestDir, "notes.txt"), []byte("not a manifest"))
	b.put(path.Join(root, dataDir, "p0", "state.bin"), []byte("not a segment"))
	b.put(path.Join(root, dataDir, "state.bin"), []byte("not a segment"))

	for _, tc := range storesOf(t, b) {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			for _, name := range []string{"all", "sample"} {
				t.Run(name, func(t *testing.T) {
					t.Parallel()

					s := newTestStreamer(t, tc.store)

					segments := collect(t, func(out chan<- Segment) error {
						if name == "all" {
							return s.StreamAll(t.Context(), out, Handlers{})
						}

						return s.StreamSample(t.Context(), 8, out, Handlers{})
					})

					for _, seg := range segments {
						assert.True(t, isSegment(seg.Path), "streamed %q, want segments only", seg.Path)
					}

					assert.Equal(t, int64(2), s.Stats().ManifestsFound, "want the 2 manifests of the backup")
				})
			}
		})
	}
}

func TestStreamSample_StrayFilesOfAStreamWithoutManifests(t *testing.T) {
	t.Parallel()

	root := path.Join(testBackupID, namespacesDir, testNS, string(QueryStream))

	b := newTestBackupTree(t, 2, 2, 0, 0)
	for p := range 2 {
		b.remove(b.manifestPath(p))
	}

	b.put(path.Join(root, dataDir, "p0", "state.bin"), []byte("not a segment"))
	b.put(path.Join(root, dataDir, "p1", "state.bin"), []byte("not a segment"))

	for _, tc := range storesOf(t, b) {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			for _, name := range []string{"all", "sample"} {
				t.Run(name, func(t *testing.T) {
					t.Parallel()

					s := newTestStreamer(t, tc.store)

					segments := collect(t, func(out chan<- Segment) error {
						if name == "all" {
							return s.StreamAll(t.Context(), out, Handlers{})
						}

						return s.StreamSample(t.Context(), 8, out, Handlers{})
					})

					require.NotEmpty(t, segments, "want the segments of the data directories")

					for _, seg := range segments {
						assert.True(t, isSegment(seg.Path), "streamed %q, want segments only", seg.Path)
					}
				})
			}
		})
	}
}

// A listing is what bounds the sample drawn from a directory of any size: past
// the scan limit a sample is drawn from what was scanned. The count of the
// records lists every manifest all the same.
func TestStreamSample_ScanLimitBoundsTheListing(t *testing.T) {
	t.Parallel()

	b := newTestBackupTree(t, 4, 4, 0, 0)

	for _, tc := range storesOf(t, b) {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			s := newTestStreamer(t, tc.store, WithScanLimit(1))

			segments := collect(t, func(out chan<- Segment) error {
				return s.StreamSample(t.Context(), 4, out, Handlers{})
			})

			require.NotEmpty(t, segments, "StreamSample() want a sample of what it scanned")

			// One manifest per listing was scanned, so the sample comes out
			// of one manifest of the one unit.
			manifests := make(map[string]bool)
			for _, seg := range segments {
				manifests[seg.Manifest] = true
			}

			assert.Len(t, manifests, 1, "manifests sampled from, want the one the scan limit allowed")
			assert.EqualValues(t, 4, s.Stats().ManifestsRead, "manifests the count of the records read")
		})
	}
}

func TestStreamSample_ScanLimitBoundsAStreamWithoutManifests(t *testing.T) {
	t.Parallel()

	b := newTestBackupTree(t, 2, 8, 0, 0)
	for p := range 2 {
		b.remove(b.manifestPath(p))
	}

	for _, tc := range storesOf(t, b) {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			s := newTestStreamer(t, tc.store, WithScanLimit(2))

			segments := collect(t, func(out chan<- Segment) error {
				return s.StreamSample(t.Context(), 4, out, Handlers{})
			})

			require.NotEmpty(t, segments, "StreamSample() want a sample of what it scanned")

			for _, seg := range segments {
				assert.True(t, isSegment(seg.Path), "streamed %q, want segments only", seg.Path)
			}
		})
	}
}

// A stream directory holds the directories of its nodes, and it may hold other
// things too. Neither its own manifest directory nor a directory that is not a
// unit is mistaken for a node.
func TestStreamAll_StreamDirectoryHoldingMoreThanItsNodes(t *testing.T) {
	t.Parallel()

	b := newTestBackupTree(t, 1, 2, 1, 2)
	root := path.Join(testBackupID, namespacesDir, testNS, string(ChangeStream))

	b.put(path.Join(root, manifestDir, "stray-0000181275309.json"), []byte("{}"))
	b.put(path.Join(root, "tmp", "leftover.txt"), []byte("not a unit"))

	want := b.recordedSegments()

	for _, tc := range storesOf(t, b) {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			s := newTestStreamer(t, tc.store)

			segments := collect(t, func(out chan<- Segment) error {
				return s.StreamAll(t.Context(), out, Handlers{})
			})

			require.Len(t, paths(segments), len(want), "want the segments of the backup: %v", want)
		})
	}
}

// A manifest naming a segment outside the storage is unusable, whichever way
// the backup is walked.
func TestStreaming_ManifestNamingASegmentOutsideTheStorage(t *testing.T) {
	t.Parallel()

	b := newTestBackupTree(t, 1, 2, 0, 0)
	b.put(b.manifestPath(0), testManifest(testNS, 0, []testSegment{
		{name: "../../elsewhere/evil.seg", size: 64},
	}))

	for _, name := range []string{"all", "sample"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			root := t.TempDir()
			writeBackup(t, root, b)
			s := newTestStreamer(t, &localStore{root: root})

			segments := collect(t, func(out chan<- Segment) error {
				if name == "all" {
					return s.StreamAll(t.Context(), out, Handlers{Issue: issuesOf(s).handle})
				}

				return s.StreamSample(t.Context(), 4, out, Handlers{Issue: issuesOf(s).handle})
			})

			for _, seg := range segments {
				assert.NotContains(t, seg.Path, "elsewhere", "want a segment outside the storage to be refused")
			}

			stats := s.Stats()
			issues := issuesOf(s).all()

			require.Equal(t, int64(1), stats.ManifestIssues, "stats = %+v, want the manifest reported as unusable", stats)
			require.Len(t, issues, 1, "stats = %+v, want the manifest reported as unusable", stats)

			assert.ErrorIs(t, issues[0].Err, ErrManifestUnusable)
		})
	}
}

// A directory that turned out to hold more than its manifests recorded is
// listed a second time to name what is in it, and a storage that stops
// answering in between ends the run.
func TestStreamAll_SecondListingOfADirectoryFails(t *testing.T) {
	t.Parallel()

	b := newTestBackupTree(t, 1, 2, 0, 0)
	dir := path.Join(testBackupID, namespacesDir, testNS, string(QueryStream), dataDir, "p0")
	b.put(path.Join(dir, "extra.seg"), segmentBody(32))

	var listed atomic.Int64

	s := newFaultyStreamer(t, b, func(st *faultyStore) {
		st.failFiles = func(d string) error {
			// The first listing counts what the directory holds; the second
			// names the segments no manifest recorded in it.
			if d == dir && listed.Add(1) > 1 {
				return errStorage
			}

			return nil
		}
	})

	err := drain(func(out chan<- Segment) error { return s.StreamAll(t.Context(), out, Handlers{}) })
	require.ErrorIs(t, err, errStorage, "want the storage failure")
}

// A canceled run stops where it is instead of blocking on a consumer that
// stopped reading, whichever kind of segment it was about to hand over.
func TestStreaming_SendingIntoACanceledRun(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	writeBackup(t, root, newTestBackupTree(t, 1, 1, 0, 0))
	s := newTestStreamer(t, &localStore{root: root})

	u := unit{
		namespace: testNS,
		stream:    QueryStream,
		root:      path.Join(testBackupID, namespacesDir, testNS, string(QueryStream)),
		loose:     []file{{Path: "s.seg", Size: 64}},
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	// Nothing reads from the channel, so a run that did not give up would
	// block here forever.
	out := make(chan Segment)

	require.ErrorIs(t, s.streamLoose(ctx, &u, out), context.Canceled, "streamLoose()")

	data := u.data()
	known := []file{
		// Neither a file of another directory nor one that is not a segment
		// is a segment of this one that no manifest recorded, so neither is
		// sent and neither is stopped by the canceled run.
		{Path: path.Join(data, "p0", "elsewhere.seg"), Size: 64},
		{Path: path.Join(data, "state.bin"), Size: 8},
		{Path: path.Join(data, "unrecorded.seg"), Size: 64},
	}

	err := s.sendUnrecorded(ctx, &u, data, newRecorded(), known, out)
	assert.ErrorIs(t, err, context.Canceled, "sendUnrecorded()")
}

// A manifest that recorded a segment and then something unusable is reported,
// and reading it again to reconcile the directory it recorded runs into the
// same thing. Nothing can then be said about that directory, so nothing is.
func TestStreamAll_ManifestThatBreaksHalfway(t *testing.T) {
	t.Parallel()

	root := path.Join(testBackupID, namespacesDir, testNS, string(QueryStream))
	good := path.Join(root, dataDir, "p0", "7-0000000000-000000.seg")

	b := newTestBackup(testBackupID)
	b.put(good, segmentBody(64))
	b.put(path.Join(root, dataDir, "p0", "extra.seg"), segmentBody(32))
	b.put(path.Join(root, manifestDir, fmt.Sprintf(testManifestName, 0, 0)),
		testManifest(testNS, 0, []testSegment{
			{name: good, size: 64},
			{name: "../../elsewhere/evil.seg", size: 64},
		}))

	rootDir := t.TempDir()
	writeBackup(t, rootDir, b)
	s := newTestStreamer(t, &localStore{root: rootDir})

	segments := collect(t, func(out chan<- Segment) error { return s.StreamAll(t.Context(), out, Handlers{}) })

	for _, seg := range segments {
		assert.False(t, seg.Unrecorded, "segment %q was called unrecorded, want a directory whose manifest "+
			"cannot be read whole to be left alone", seg.Path)
	}

	assert.Equal(t, int64(1), s.Stats().ManifestIssues, "stats = %+v, want the manifest reported as unusable",
		s.Stats())
}

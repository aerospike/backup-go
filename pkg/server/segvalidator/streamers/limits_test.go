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
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aerospike/backup-go/errclass"
	"github.com/aerospike/backup-go/models"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	// testResolveBackupID is the backup the segments of the resolve tests
	// belong to.
	testResolveBackupID = "bk"
	// testDataDir is the data directory the segments of the resolve tests sit in.
	testDataDir = testResolveBackupID + "/data"
)

// A manifest error is an issue of the manifest only when its bytes caused it
// and the run did not stop the read.
func TestIsManifestIssue(t *testing.T) {
	t.Parallel()

	canceled, cancel := context.WithCancel(t.Context())
	cancel()

	tests := []struct {
		name string
		ctx  context.Context
		err  error
		want bool
	}{
		{name: "unusable manifest", ctx: t.Context(), err: ErrManifestUnusable, want: true},
		{name: "missing segment", ctx: t.Context(), err: ErrSegmentMissing, want: true},
		{name: "storage failing", ctx: t.Context(), err: errStorage},
		{name: "read the run stopped", ctx: canceled, err: ErrManifestUnusable},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, isManifestIssue(tt.ctx, tt.err))
		})
	}
}

// The partition of a manifest names one directory of the data directory, and a
// segment named by its bare name one file of it.
func TestDecodeManifest_PartitionNamesOneDirectory(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		give    string
		want    string
		wantErr bool
	}{
		{name: "partition id", give: `7`, want: "p7"},
		{name: "partition id out of range", give: `4096`, wantErr: true},
		{name: "negative partition id", give: `-1`, wantErr: true},
		{name: "fractional partition id", give: `1.5`, wantErr: true},
		{name: "partition id with a leading zero", give: `07`, wantErr: true},
		{name: "directory named directly", give: `"node-a"`, want: "node-a"},
		{name: "path leaving the data directory", give: `"../../../other"`, wantErr: true},
		{name: "parent directory", give: `".."`, wantErr: true},
		{name: "current directory", give: `"."`, wantErr: true},
		{name: "backslash in name", give: `"a\\b"`, wantErr: true},
		{name: "control character in name", give: `"a\u0000b"`, wantErr: true},
		{name: "name longer than a file name", give: `"` + strings.Repeat("a", maxNameLength+1) + `"`, wantErr: true},
		{name: "empty name", give: `""`, wantErr: true},
		// A partition written as null is one the manifest does not name.
		{name: "null", give: `null`},
		// A string names a directory, whatever it holds.
		{name: "quoted number", give: `"12"`, want: "12"},
		{name: "quoted number out of range", give: `"4096"`, want: "4096"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			header, _, err := decodeAll(t, `{"partition_id":`+tt.give+`,"segments":[]}`)
			if tt.wantErr {
				require.ErrorIs(t, err, ErrManifestUnusable)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, header.Partition)
		})
	}
}

// A segment named by a name no storage holds, or that leaves its directory, is
// refused as the manifest naming it being unusable, rather than asked of the
// storage.
func TestManifestSegment_ResolveRefusesNamesNoStorageHolds(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		give string
	}{
		{name: "current directory", give: "."},
		{name: "parent directory", give: ".."},
		{name: "control character", give: "a\x00b.seg"},
		{name: "control character in a path", give: "bk/ns/a\nb/x.seg"},
		{name: "element longer than a file name", give: strings.Repeat("a", maxNameLength+1)},
		{name: "path longer than a key", give: testResolveBackupID + "/" + strings.Repeat("a/", maxKeyLength/2+1) + "x.seg"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := manifestSegment{SegmentName: tt.give}.resolve("", testResolveBackupID, testDataDir, "p0")
			require.ErrorIs(t, err, ErrManifestUnusable)
		})
	}
}

// A segment named the way the server names one is resolved, below a path the
// backup was written under whatever its elements are, as long as the whole key
// is one a storage holds.
func TestManifestSegment_ResolveTakesServerNames(t *testing.T) {
	t.Parallel()

	const name = "7-0000000001-00000a.seg"

	longElement := strings.Repeat("a", maxNameLength+1)

	tests := []struct {
		name    string
		give    string
		prefix  string
		data    string
		want    string
		wantErr bool
	}{
		{name: "bare name", give: name, data: testDataDir, want: testDataDir + "/p0/" + name},
		{
			name: "under a path with a long element", give: name,
			data: longElement + "/" + testDataDir, want: longElement + "/" + testDataDir + "/p0/" + name,
		},
		{
			name: "full path under a path with a long element", give: testDataDir + "/p0/" + name,
			prefix: longElement, data: longElement + "/" + testDataDir,
			want: longElement + "/" + testDataDir + "/p0/" + name,
		},
		{
			name: "key longer than a storage takes", give: name,
			data: strings.Repeat(longElement+"/", 4), wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := manifestSegment{SegmentName: tt.give}.resolve(tt.prefix, testResolveBackupID, tt.data, "p0")
			if tt.wantErr {
				require.ErrorIs(t, err, ErrManifestUnusable)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

// The path a backup was written under is held to what a key prefix can be: no
// control character and no longer than a key, whatever the length of its
// elements.
func TestCleanPrefix_RefusesPrefixesNoStorageHolds(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		give    string
		wantErr bool
	}{
		{name: "long element", give: strings.Repeat("a", maxNameLength+1) + "/backups"},
		{name: "control character", give: "back\x01ups", wantErr: true},
		{name: "longer than a key", give: strings.Repeat("a", maxKeyLength+1), wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := cleanPrefix(tt.give)
			if tt.wantErr {
				require.ErrorIs(t, err, errclass.ErrInvalidConfig)

				return
			}

			require.NoError(t, err)
		})
	}
}

// A path longer than the system takes names no file of a local storage.
func TestLocalStore_NameTooLongIsNoSegment(t *testing.T) {
	t.Parallel()

	_, err := (&localStore{root: t.TempDir()}).open(t.Context(), strings.Repeat("a", maxNameLength+1)+".seg")
	require.ErrorIs(t, err, ErrSegmentMissing)
}

// What a manifest says beyond its segments is walked over, however it nests,
// a number no float holds included.
func TestDecodeManifest_UnknownFieldsAreSkipped(t *testing.T) {
	t.Parallel()

	header, segments, err := decodeAll(t, `{"extra":{"a":[1e400,{"b":"c"},[]],"d":null},"namespace":"ns1",`+
		`"more":"text","segments":[{"segment_name":"a.seg","size":1,"checksum":"00000000"}],"tail":[[[]]]}`)
	require.NoError(t, err)

	assert.Equal(t, "ns1", header.Namespace)
	require.Len(t, segments, 1)
	assert.Equal(t, "a.seg", segments[0].SegmentName)
}

// openCounting tracks the downloads of a store open at once.
type openCounting struct {
	store

	opened atomic.Int64
	most   atomic.Int64
}

func (c *openCounting) open(ctx context.Context, storagePath string) (io.ReadCloser, error) {
	body, err := c.store.open(ctx, storagePath)
	if err != nil {
		return nil, err
	}

	n := c.opened.Add(1)
	for {
		most := c.most.Load()
		if n <= most || c.most.CompareAndSwap(most, n) {
			break
		}
	}

	// Long enough for the reads of several units to overlap.
	time.Sleep(time.Millisecond)

	return &countedBody{ReadCloser: body, opened: &c.opened}, nil
}

// countedBody tells openCounting when it is closed.
type countedBody struct {
	io.ReadCloser

	opened *atomic.Int64
}

func (b *countedBody) Close() error {
	b.opened.Add(-1)

	return b.ReadCloser.Close()
}

// The manifests of all units are read out of one pool, so no more of them are
// read at once than the concurrency, however many units are counted at once.
func TestCountManifestRecords_ReadsShareOnePool(t *testing.T) {
	t.Parallel()

	const concurrency = 2

	b := newTestBackupTree(t, 8, 1, 0, 0)
	for n := range 6 {
		b.changeNode(fmt.Sprintf("BB951D8A16D%04X", n), 1)
	}

	root := t.TempDir()
	writeBackup(t, root, b)

	st := &openCounting{store: &localStore{root: root}}
	s := newTestStreamer(t, st, WithConcurrency(concurrency))

	units, _, err := s.restoredUnits(t.Context())
	require.NoError(t, err)

	require.NoError(t, s.countManifestRecords(t.Context(), units, countedUnits(units), nil))
	assert.LessOrEqual(t, st.most.Load(), int64(concurrency), "manifests read at once")
}

// A sample describes the segments it picks by all of what their manifest says,
// even what it says after them: a segment named by its bare name is located by
// a partition written after it.
func TestStreamSample_SegmentsAreDescribedByTheWholeManifest(t *testing.T) {
	t.Parallel()

	b := newTestBackupTree(t, 1, 1, 0, 0)
	segmentPath := b.recorded[0]
	b.put(b.manifestPath(0), []byte(fmt.Sprintf(
		`{"segments":[{"segment_name":%q,"size":%d,"checksum":%q,"record_count":1}],"partition_id":0}`,
		path.Base(segmentPath), len(b.files[segmentPath]), testChecksum)))

	for _, sc := range storesOf(t, b) {
		t.Run(sc.name, func(t *testing.T) {
			t.Parallel()

			s := newTestStreamer(t, sc.store)

			segments := collect(t, func(out chan<- Segment) error { return s.StreamSample(t.Context(), 1, false, out, Handlers{}) })
			require.Len(t, segments, 1)
			assert.Equal(t, segmentPath, segments[0].Path)
		})
	}
}

// A streamer serves one run at a time.
func TestStreamer_OneRunAtATime(t *testing.T) {
	t.Parallel()

	b := newTestBackupTree(t, 2, 2, 0, 0)

	root := t.TempDir()
	writeBackup(t, root, b)
	s := newTestStreamer(t, &localStore{root: root})

	// The first run waits on its consumer, which is not reading yet.
	first := make(chan Segment)
	done := make(chan error, 1)

	go func() { done <- s.StreamAll(t.Context(), first, Handlers{}) }()

	require.Eventually(t, s.running.Load, time.Second, time.Millisecond, "first run started")

	second := make(chan Segment)
	refused := Handlers{
		Started:  func() { t.Error("Started called for a run that did not start") },
		Finished: func(*Stats) { t.Error("Finished called for a run that did not start") },
	}
	require.ErrorIs(t, s.StreamSample(t.Context(), 1, false, second, refused), ErrRunning)

	_, open := <-second
	assert.False(t, open, "out of the refused run left open")

	for range first {
		continue
	}

	require.NoError(t, <-done)
	assert.False(t, s.running.Load(), "run over")

	// A run that starts reports nothing of the run before it from the moment
	// it says it started.
	var (
		atStart Stats
		called  bool
		atEnd   *Stats
	)

	handlers := Handlers{
		Started: func() {
			called = true
			atStart = s.Stats()
		},
		Finished: func(stats *Stats) { atEnd = stats },
	}

	require.NoError(t, drain(func(out chan<- Segment) error { return s.StreamSample(t.Context(), 1, false, out, handlers) }))
	require.True(t, called, "Started not called for a run that started")
	require.NotNil(t, atEnd, "Finished not called for a run that is over")
	assert.True(t, atEnd.Named, "naming of the run over not reported")
	assert.True(t, atEnd.CountDone, "count of the run over not reported")
	assert.Zero(t, atStart.Segments, "segments of the run before reported at start")
	assert.False(t, atStart.Named, "naming of the run before reported at start")
	assert.False(t, atStart.CountDone, "count of the run before reported at start")
}

// A directory where a segment is looked for is no segment, as a key below
// which objects sit is no object of a bucket.
func TestLocalStore_DirectoryIsNoSegment(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(root, "bk", "a.seg"), 0o750))

	_, err := (&localStore{root: root}).open(t.Context(), "bk/a.seg")
	require.ErrorIs(t, err, ErrSegmentMissing)
}

// A streamer retries by the default policy unless told otherwise, and by none
// when given no policy.
func TestWithRetryPolicy(t *testing.T) {
	t.Parallel()

	client := &flakyBucket{}

	byDefault, err := NewS3(client, testBucket, testBackupID)
	require.NoError(t, err)
	assert.Equal(t, models.NewDefaultRetryPolicy(), byDefault.options.retryPolicy)

	none, err := NewS3(client, testBucket, testBackupID, WithRetryPolicy(nil))
	require.NoError(t, err)
	assert.Nil(t, none.options.retryPolicy)

	st, ok := none.segments.(*s3Store)
	require.True(t, ok, "segments of an S3 streamer")
	assert.Nil(t, st.retry, "downloads retried with no policy")

	_, err = NewS3(client, testBucket, testBackupID, WithRetryPolicy(models.NewRetryPolicy(0, 0.5, 1, nil)))
	require.ErrorIs(t, err, errclass.ErrInvalidConfig, "invalid policy")
}

// A manifest holding one value larger than any the server writes is refused
// as unusable rather than read whole into memory, whichever field holds it,
// while a manifest recording many small segments is read whatever its size.
func TestDecodeManifest_ValueTooLarge(t *testing.T) {
	t.Parallel()

	// A value is refused once reading it took more than the limit, which a
	// value a few times as large always does.
	huge := strings.Repeat("a", 4*maxManifestValue)

	// smallSegment is a segment entry the size the server writes one.
	const smallSegment = `{"segment_name":"a.seg","size":1}`

	tests := []struct {
		name    string
		give    string
		wantErr bool
	}{
		{
			name:    "segment name",
			give:    `{"segments":[{"segment_name":"` + huge + `","size":1}]}`,
			wantErr: true,
		},
		{
			name:    "field skipped over",
			give:    `{"comment":"` + huge + `","segments":[]}`,
			wantErr: true,
		},
		{
			name:    "key",
			give:    `{"` + huge + `":1,"segments":[]}`,
			wantErr: true,
		},
		{
			name: "segment name of half the limit",
			give: `{"segments":[{"segment_name":"` + strings.Repeat("a", maxManifestValue/2) + `","size":1}]}`,
		},
		{
			name: "many small segments",
			give: `{"segments":[` + strings.Repeat(smallSegment+`,`, maxManifestValue/16) + smallSegment + `]}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, _, err := decodeAll(t, tt.give)
			if tt.wantErr {
				require.ErrorIs(t, err, ErrManifestUnusable)
				require.ErrorIs(t, err, errValueTooLarge)

				return
			}

			require.NoError(t, err)
		})
	}
}

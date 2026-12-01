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
	"os"
	"path"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	runFull    = "full run"
	runSampled = "sampled run"

	msgCountDone          = "count done"
	msgCountErr           = "count failed"
	msgSegmentsCounted    = "segments counted"
	msgDataListed         = "data directories listed"
	msgNamingOver         = "naming over"
	msgSegmentsNamed      = "segments named"
	msgDirectoriesCounted = "directories counted"
	msgSample             = "sample"

	storeLocal = "local"
	storeS3    = "s3"

	partP0  = "p0"
	partP1  = "p1"
	partP2  = "p2"
	flatDir = "flat"

	// testTimeout bounds how long a test waits for something that, when the
	// code is right, happens at once.
	testTimeout = 10 * time.Second
)

// dataPart is what the path of every data directory holds.
const dataPart = "/" + dataDir + "/"

// isDataDir reports whether a listed directory is a data directory or below
// one.
func isDataDir(dir string) bool {
	return strings.Contains(dir+"/", dataPart)
}

// queryDataPath locates a file in the data directory of the query stream.
func queryDataPath(elem ...string) string {
	return path.Join(append([]string{testBackupID, namespacesDir, testNS, string(QueryStream), dataDir}, elem...)...)
}

// streamRun runs StreamAll when full is set, and draws a sample of n
// otherwise.
func streamRun(ctx context.Context, s *Streamer, full bool, n int, out chan<- Segment) error {
	if full {
		return s.StreamAll(ctx, out, Handlers{})
	}

	return s.StreamSample(ctx, n, false, out, Handlers{})
}

// pollStats reads the stats of s until the function it returns is called.
func pollStats(s *Streamer) func() {
	done := make(chan struct{})
	polled := make(chan struct{})

	go func() {
		defer close(polled)

		for {
			select {
			case <-done:
				return
			default:
				_ = s.Stats()
			}
		}
	}()

	return func() {
		close(done)
		<-polled
	}
}

// Every run counts the segments the backup holds, however small its sample, so
// the report tells the size of the backup next to how much of it was checked.
func TestStreaming_CountsTheSegmentsTheBackupHolds(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// full runs StreamAll instead of drawing a sample.
		full                 bool
		partitions           int
		segmentsPerPartition int
		nodes                int
		segmentsPerNode      int
		// loose is the number of segments put in the data directory of the
		// query stream itself, next to its partitions.
		loose      int
		sampleSize int
		// noManifests removes the query stream manifests, so the sample is
		// drawn from the data directories.
		noManifests bool
		// scanLimit bounds the listings drawing the sample, and must not bound
		// the count.
		scanLimit int
		want      int64
	}{
		{
			name:       "query stream only",
			partitions: 6, segmentsPerPartition: 5,
			sampleSize: 3,
			want:       30,
		},
		{
			name:       "query and change streams",
			partitions: 4, segmentsPerPartition: 3,
			nodes: 2, segmentsPerNode: 4,
			sampleSize: 5,
			want:       20,
		},
		{
			name:       "sample bigger than the backup",
			partitions: 2, segmentsPerPartition: 2,
			sampleSize: 50,
			want:       4,
		},
		{
			name:       "stream without manifests",
			partitions: 3, segmentsPerPartition: 4,
			sampleSize:  2,
			noManifests: true,
			want:        12,
		},
		{
			name:       "scan limit does not bound the count",
			partitions: 3, segmentsPerPartition: 8,
			sampleSize:  2,
			noManifests: true,
			scanLimit:   1,
			want:        24,
		},
		{
			name:       "loose segments next to the partitions",
			partitions: 3, segmentsPerPartition: 2,
			loose:      4,
			sampleSize: 2,
			want:       10,
		},
		{
			name:       "data directory too large to be told apart",
			partitions: 2, segmentsPerPartition: 2,
			loose:      maxLooseSegments + 1,
			sampleSize: 2,
			want:       maxLooseSegments + 5,
		},
		{
			name:       runFull,
			full:       true,
			partitions: 4, segmentsPerPartition: 3,
			nodes: 2, segmentsPerNode: 4,
			want: 20,
		},
		{
			name:       "full run of a stream without manifests",
			full:       true,
			partitions: 3, segmentsPerPartition: 4,
			noManifests: true,
			want:        12,
		},
		{
			name:       "full run with loose segments",
			full:       true,
			partitions: 3, segmentsPerPartition: 2,
			loose: 4,
			want:  10,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := newTestBackupTree(t, tt.partitions, tt.segmentsPerPartition, tt.nodes, tt.segmentsPerNode)

			for i := range tt.loose {
				b.put(queryDataPath(fmt.Sprintf("loose-%06d.seg", i)), segmentBody(16))
			}

			if tt.noManifests {
				for p := range tt.partitions {
					b.remove(b.manifestPath(p))
				}
			}

			var opts []Option
			if tt.scanLimit > 0 {
				opts = append(opts, WithScanLimit(tt.scanLimit))
			}

			for _, tc := range storesOf(t, b) {
				t.Run(tc.name, func(t *testing.T) {
					t.Parallel()

					s := newTestStreamer(t, tc.store, opts...)

					// Stats are read all along the run, as a progress report
					// reads them.
					stop := pollStats(s)

					segments := collect(t, func(out chan<- Segment) error {
						return streamRun(t.Context(), s, tt.full, tt.sampleSize, out)
					})

					stop()

					stats := s.Stats()

					require.NotEmpty(t, segments, "want segments named")
					assert.True(t, stats.Named, msgNamingOver)
					assert.Equal(t, int64(len(segments)), stats.Segments, msgSegmentsNamed)
					assert.Equal(t, tt.want, stats.SegmentsCounted, msgSegmentsCounted)
					assert.Equal(t, tt.want, stats.SegmentsEstimate, "estimate once counted")
					assert.True(t, stats.CountDone, msgCountDone)
					require.NoError(t, stats.CountErr, msgCountErr)
					assert.Positive(t, stats.DirectoriesToCount, "directories to count")
					assert.Equal(t, stats.DirectoriesToCount, stats.DirectoriesCounted, msgDirectoriesCounted)
				})
			}
		})
	}
}

// A count that fails does not fail the run: the sample is named all the same,
// and the failure is reported for the total to be told unknown.
func TestStreamSample_FailedCountDoesNotFailTheRun(t *testing.T) {
	t.Parallel()

	b := newTestBackupTree(t, 4, 3, 0, 0)

	// A sample is drawn from the manifests, so only the count lists the data.
	s := newFaultyStreamer(t, b, func(st *faultyStore) {
		st.failFiles = failingOn(dataPart)
	})

	segments := collect(t, func(out chan<- Segment) error {
		return s.StreamSample(t.Context(), 3, false, out, Handlers{})
	})

	stats := s.Stats()

	assert.Len(t, segments, 3, msgSample)
	assert.True(t, stats.CountDone, msgCountDone)
	require.ErrorIs(t, stats.CountErr, errStorage, msgCountErr)
}

// A unit the count gave up on is listed by the run itself, which still finds
// the segments no manifest names, and the count is reported failed.
func TestStreamAll_CountGivenUpIsListedAgain(t *testing.T) {
	t.Parallel()

	b := newTestBackupTree(t, 3, 2, 1, 2)
	extra := queryDataPath(partP0, "extra.seg")
	b.put(extra, segmentBody(48))

	s := newFaultyStreamer(t, b, func(st *faultyStore) {
		st.failFiles = once(failingOn("/" + partP0))
	})

	segments := collect(t, func(out chan<- Segment) error {
		return s.StreamAll(t.Context(), out, Handlers{})
	})

	stats := s.Stats()

	require.ErrorIs(t, stats.CountErr, errStorage, msgCountErr)

	var unrecorded []string

	for _, seg := range segments {
		if seg.Unrecorded {
			unrecorded = append(unrecorded, seg.Path)
		}
	}

	assert.Equal(t, []string{extra}, unrecorded, "unrecorded segments named")
}

// gatedStore holds the listings of the data directories until it is opened,
// which keeps a count going for as long as a test needs. The directories pass
// lets through are not held.
type gatedStore struct {
	store

	gate chan struct{}
	pass func(dir string) bool
}

func newGatedStore(st store) *gatedStore {
	return &gatedStore{store: st, gate: make(chan struct{})}
}

func (g *gatedStore) limited(limit *limiter) store {
	gated := *g
	gated.store = limitStore(g.store, limit)

	return &gated
}

func (g *gatedStore) listPaths(ctx context.Context, dir string, fn func(string) error) error {
	if isDataDir(dir) && (g.pass == nil || !g.pass(dir)) {
		select {
		case <-g.gate:
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	return g.store.listPaths(ctx, dir, fn)
}

// drainUntilClosed reads out until it is closed, failing the test if it is not
// closed in time.
func drainUntilClosed(t *testing.T, out <-chan Segment) {
	t.Helper()

	timeout := time.After(testTimeout)

	for {
		select {
		case _, ok := <-out:
			if !ok {
				return
			}
		case <-timeout:
			require.FailNow(t, "out was not closed")
		}
	}
}

// A sample is sent and out closed while the count is still going, so the
// segments are checked without waiting for it, and the run returns once the
// count is done.
func TestStreamSample_ClosesOutBeforeTheCountIsDone(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	writeBackup(t, root, newTestBackupTree(t, 4, 3, 1, 2))

	st := newGatedStore(&localStore{root: root})
	s := newTestStreamer(t, st)

	out := make(chan Segment)
	done := make(chan error, 1)

	go func() { done <- s.StreamSample(t.Context(), 3, false, out, Handlers{}) }()

	drainUntilClosed(t, out)

	stats := s.Stats()
	assert.True(t, stats.Named, msgNamingOver)
	assert.False(t, stats.CountDone, "count over before the data was listed")

	close(st.gate)
	require.NoError(t, <-done)

	stats = s.Stats()
	assert.True(t, stats.CountDone, msgCountDone)
	assert.EqualValues(t, 14, stats.SegmentsCounted, msgSegmentsCounted)
}

// A sample canceled once it is sent, when nothing but the count is left, is
// canceled rather than a sample whose count failed.
func TestStreamSample_CanceledWhileCounting(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	writeBackup(t, root, newTestBackupTree(t, 4, 3, 0, 0))

	// The gate is never opened, so the count is going when the run is
	// canceled.
	s := newTestStreamer(t, newGatedStore(&localStore{root: root}))

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	out := make(chan Segment)
	done := make(chan error, 1)

	go func() { done <- s.StreamSample(ctx, 3, false, out, Handlers{}) }()

	drainUntilClosed(t, out)
	cancel()

	require.ErrorIs(t, <-done, context.Canceled)
}

// While a run over every segment counts, its stats estimate the total from
// what was counted so far.
func TestStreamAll_EstimatesWhileCounting(t *testing.T) {
	t.Parallel()

	const (
		partitions = 8
		perPart    = 3
	)

	root := t.TempDir()
	writeBackup(t, root, newTestBackupTree(t, partitions, perPart, 0, 0))

	// Two partitions are counted, the others held.
	st := newGatedStore(&localStore{root: root})
	st.pass = func(dir string) bool {
		return strings.HasSuffix(dir, "/"+partP0) || strings.HasSuffix(dir, "/"+partP1)
	}

	s := newTestStreamer(t, st)

	done := make(chan error, 1)

	go func() {
		done <- drain(func(out chan<- Segment) error {
			return s.StreamAll(t.Context(), out, Handlers{})
		})
	}()

	require.Eventually(t, func() bool {
		return s.Stats().DirectoriesCounted == 2
	}, testTimeout, time.Millisecond, msgDirectoriesCounted)

	stats := s.Stats()
	assert.False(t, stats.CountDone, "count over while held")
	assert.EqualValues(t, 2*perPart, stats.SegmentsCounted, msgSegmentsCounted)
	assert.EqualValues(t, partitions*perPart, stats.SegmentsEstimate, "estimate")

	close(st.gate)
	require.NoError(t, <-done)
}

// trackingS3 records the most requests that were in flight at once.
type trackingS3 struct {
	S3API

	inFlight atomic.Int64
	most     atomic.Int64
}

func (c *trackingS3) track() func() {
	n := c.inFlight.Add(1)

	for {
		most := c.most.Load()
		if n <= most || c.most.CompareAndSwap(most, n) {
			break
		}
	}

	// Long enough for requests of the parts of a run to overlap.
	time.Sleep(time.Millisecond)

	return func() { c.inFlight.Add(-1) }
}

func (c *trackingS3) ListObjectsV2(ctx context.Context, in *s3.ListObjectsV2Input, opts ...func(*s3.Options),
) (*s3.ListObjectsV2Output, error) {
	defer c.track()()

	return c.S3API.ListObjectsV2(ctx, in, opts...)
}

func (c *trackingS3) GetObject(ctx context.Context, in *s3.GetObjectInput, opts ...func(*s3.Options),
) (*s3.GetObjectOutput, error) {
	defer c.track()()

	return c.S3API.GetObject(ctx, in, opts...)
}

// The count and the naming send their requests at the same time, and together
// they stay within the concurrency asked for.
func TestNewS3_RequestsShareTheConcurrency(t *testing.T) {
	t.Parallel()

	const concurrency = 2

	tests := []struct {
		name string
		full bool
	}{
		{name: runFull, full: true},
		{name: runSampled},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := newTestBackupTree(t, 16, 4, 2, 4)
			client := &trackingS3{S3API: newFakeBucket(b.files)}

			s, err := NewS3(client, testBucket, testBackupID, WithConcurrency(concurrency), WithSeed(1))
			require.NoError(t, err)

			// The segments are not downloaded, which is not part of the limit.
			collect(t, func(out chan<- Segment) error {
				return streamRun(t.Context(), s, tt.full, 8, out)
			})

			assert.Positive(t, client.most.Load(), "requests sent")
			assert.LessOrEqual(t, client.most.Load(), int64(concurrency), "requests in flight at once")
		})
	}
}

// dataListings are the listings of data directories st made, in the order
// they started.
func dataListings(st *countingStore) []string {
	var data []string

	for _, dir := range st.listings() {
		if isDataDir(dir) {
			data = append(data, dir)
		}
	}

	return data
}

// A run over every segment finds the segments no manifest names from what the
// count of the backup listed, so it lists every data directory once.
func TestStreamAll_ListsTheDataOnce(t *testing.T) {
	t.Parallel()

	b := newTestBackupTree(t, 6, 3, 2, 3)
	root := t.TempDir()
	writeBackup(t, root, b)

	st := &countingStore{store: &localStore{root: root}}
	s := newTestStreamer(t, st)

	segments := collect(t, func(out chan<- Segment) error {
		return s.StreamAll(t.Context(), out, Handlers{})
	})

	require.NotEmpty(t, segments, "StreamAll() want every segment")

	data := dataListings(st)
	require.NotEmpty(t, data, msgDataListed)
	assert.Len(t, unique(data), len(data), "data directories listed more than once: %v", data)
}

// A sample, which never waits for the count, lists the largest directories
// first, the change stream keeping all the segments of a node in one. A run
// over every segment waits for the count of each unit it names, so it counts
// them in the order it names them: the query stream first.
func TestStreaming_CountOrder(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		full       bool
		wantStream Stream
	}{
		{name: runFull, full: true, wantStream: QueryStream},
		{name: runSampled, wantStream: ChangeStream},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			root := t.TempDir()
			writeBackup(t, root, newTestBackupTree(t, 6, 2, 2, 8))

			st := &countingStore{store: &localStore{root: root}}

			// One listing at a time makes the order the count starts them in.
			s := newTestStreamer(t, st, WithConcurrency(1))

			collect(t, func(out chan<- Segment) error {
				return streamRun(t.Context(), s, tt.full, 2, out)
			})

			data := dataListings(st)
			require.NotEmpty(t, data, msgDataListed)
			assert.Contains(t, data[0], "/"+string(tt.wantStream)+"/", "first directory counted")
		})
	}
}

// A streamer serves more than one run, each of them counting from scratch.
func TestStreaming_RunsDoNotAddUp(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	writeBackup(t, root, newTestBackupTree(t, 4, 3, 0, 0))

	s := newTestStreamer(t, &localStore{root: root})

	for range 2 {
		segments := collect(t, func(out chan<- Segment) error {
			return s.StreamSample(t.Context(), 2, false, out, Handlers{})
		})

		stats := s.Stats()

		assert.Len(t, segments, 2, msgSample)
		assert.EqualValues(t, 2, stats.Segments, msgSegmentsNamed)
		assert.EqualValues(t, 12, stats.SegmentsCounted, msgSegmentsCounted)
	}
}

func TestEstimateSegments(t *testing.T) {
	t.Parallel()

	// unitState is how far the count of one unit went.
	type unitState struct {
		partitions, listed int
		segments, loose    int64
	}

	tests := []struct {
		name  string
		units []unitState
		want  int64
	}{
		{name: "nothing to count"},
		{
			name:  "every unit counted",
			units: []unitState{{partitions: 4, listed: 4, segments: 40}, {partitions: 1, listed: 1, segments: 7}},
			want:  47,
		},
		{
			name:  "a unit partly listed is extrapolated from its own directories",
			units: []unitState{{partitions: 4, listed: 1, segments: 10}},
			want:  40,
		},
		{
			name: "a large directory does not stand for the partitions",
			units: []unitState{
				{partitions: 1, listed: 1, segments: 1000},
				{partitions: 100, listed: 10, segments: 50},
			},
			want: 1500,
		},
		{
			name: "a unit not listed is estimated from the units of its kind",
			units: []unitState{
				{partitions: 1, listed: 1, segments: 1000},
				{partitions: 1},
				{partitions: 10, listed: 10, segments: 50},
				{partitions: 20},
			},
			want: 2150,
		},
		{
			name:  "a unit partly listed stands for the units of its kind",
			units: []unitState{{partitions: 10, listed: 5, segments: 5}, {partitions: 10}},
			want:  20,
		},
		{
			name:  "the loose segments of a unit listed are taken as they are",
			units: []unitState{{partitions: 2, listed: 2, segments: 4, loose: 3}},
			want:  7,
		},
		{
			name:  "a kind with nothing listed yet adds nothing but its loose segments",
			units: []unitState{{partitions: 1, loose: 3}, {partitions: 10, listed: 5, segments: 5}},
			want:  13,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			counts := make([]*unitCount, 0, len(tt.units))

			for _, u := range tt.units {
				counts = append(counts, &unitCount{
					partitions: u.partitions,
					listed:     u.listed,
					segments:   u.segments,
					loose:      u.loose,
				})
			}

			assert.Equal(t, tt.want, estimateSegments(counts))
		})
	}
}

// The listings and the manifests share one limit of the concurrency asked for,
// and the segment downloads, whose number is the caller's, are left off it.
func TestStreamers_ShareOneLimit(t *testing.T) {
	t.Parallel()

	const concurrency = 3

	local, err := NewLocal(t.TempDir(), testBackupID, WithConcurrency(concurrency))
	require.NoError(t, err)

	remote, err := NewS3(newFakeBucket(nil), testBucket, testBackupID, WithConcurrency(concurrency))
	require.NoError(t, err)

	tests := []struct {
		name     string
		streamer *Streamer
	}{
		{name: storeLocal, streamer: local},
		{name: storeS3, streamer: remote},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			limit := limitOf(tt.streamer.store)
			require.NotNil(t, limit, "listings and manifests limited")
			assert.Equal(t, concurrency, cap(limit.slots), "slots")
			assert.Nil(t, limitOf(tt.streamer.segments), "segment downloads limited")
		})
	}
}

// limitOf is the limit a store shares, or nil.
func limitOf(st store) *limiter {
	switch st := st.(type) {
	case *localStore:
		return st.limit
	case *s3Store:
		if c, ok := st.client.(*limitedS3); ok {
			return c.limit
		}
	}

	return nil
}

// Every request of a limited store takes a slot first, so a store whose limit
// is used up waits, and gives up when the run is canceled.
func TestLimitedStores_TakeASlot(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	b := newTestBackupTree(t, 1, 1, 0, 0)
	writeBackup(t, root, b)

	dir := queryDataPath()

	var segment string

	for p := range b.files {
		if isSegment(p) && strings.HasPrefix(p, dir) {
			segment = p
		}
	}

	require.NotEmpty(t, segment, "a segment to open")

	stores := map[string]limitable{
		storeLocal: &localStore{root: root},
		storeS3:    &s3Store{client: newFakeBucket(b.files), bucket: testBucket},
	}

	ops := []struct {
		name string
		call func(ctx context.Context, st store) error
	}{
		{name: "listLevel", call: func(ctx context.Context, st store) error {
			return st.listLevel(ctx, dir, func(levelEntry) error { return nil })
		}},
		{name: "listFiles", call: func(ctx context.Context, st store) error {
			return st.listFiles(ctx, dir, true, func(file) error { return nil })
		}},
		{name: "listPaths", call: func(ctx context.Context, st store) error {
			return st.listPaths(ctx, dir, func(string) error { return nil })
		}},
		{name: "open", call: func(ctx context.Context, st store) error {
			_, err := st.open(ctx, segment)

			return err
		}},
	}

	for name, unlimited := range stores {
		for _, op := range ops {
			t.Run(name+"/"+op.name, func(t *testing.T) {
				t.Parallel()

				limit := newLimiter(1)
				require.NoError(t, limit.acquire(t.Context()))

				ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
				defer cancel()

				err := op.call(ctx, unlimited.limited(limit))
				require.ErrorIs(t, err, context.DeadlineExceeded, "a request made without a slot")
			})
		}
	}
}

func TestLimiter(t *testing.T) {
	t.Parallel()

	var unlimited *limiter

	require.NoError(t, unlimited.acquire(t.Context()), "a nil limiter refused a slot")
	unlimited.release()

	l := newLimiter(1)
	require.NoError(t, l.acquire(t.Context()))

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	require.ErrorIs(t, l.acquire(ctx), context.Canceled, "a slot taken twice")

	l.release()
	require.NoError(t, l.acquire(t.Context()), "a slot given back was not reusable")
	l.release()
}

// A run lets go of what the count kept: a run counted in full of all of it, a
// run whose count failed of every directory, the ones of the units it counted
// in full included.
func TestStreamAll_LetsGoOfTheCount(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// failOn names the directory whose first listing fails.
		failOn string
	}{
		{name: "counted in full"},
		// One listing at a time counts the query stream in full first, and
		// the change stream, listed last, fails.
		{name: "count refused", failOn: path.Join("BB951D8A16DC700", dataDir)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			root := t.TempDir()
			writeBackup(t, root, newTestBackupTree(t, 3, 2, 1, 2))

			st := &faultyStore{store: &localStore{root: root}}
			if tt.failOn != "" {
				st.failFiles = once(failingOn(tt.failOn))
			}

			s := newTestStreamer(t, st, WithConcurrency(1))

			collect(t, func(out chan<- Segment) error {
				return s.StreamAll(t.Context(), out, Handlers{})
			})

			s.stats.mu.Lock()
			counts := s.stats.counts
			s.stats.mu.Unlock()

			if tt.failOn == "" {
				assert.Nil(t, counts, "units kept once counted")

				return
			}

			require.Error(t, s.Stats().CountErr, msgCountErr)
			require.NotEmpty(t, counts, "units kept for the estimate")

			for _, uc := range counts {
				uc.mu.Lock()
				assert.Nil(t, uc.dirs, "directories kept")
				uc.mu.Unlock()
			}
		})
	}
}

// A unit whose directories were let go of before its count is over, by the
// run naming it or by the count giving up on it, still counts what is listed.
func TestUnitCount_AddAfterLettingGo(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		letGo  func(uc *unitCount)
		closed bool
	}{
		{name: "released", letGo: (*unitCount).release},
		{name: "given up", letGo: (*unitCount).giveUp},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			uc := newUnitCounts([]unit{{partitions: []string{partP0}}}, true)[0]
			tt.letGo(uc)

			require.NotPanics(t, func() {
				uc.add(2, map[string]dirSegments{partP0: {count: 2}})
			})

			assert.EqualValues(t, 2, uc.progress().segments, msgSegmentsCounted)

			select {
			case <-uc.done:
			default:
				assert.Fail(t, "unit not counted")
			}
		})
	}
}

// A count that fails estimates what it did not get through from what it did.
func TestStreamAll_EstimatesAfterAFailedCount(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	writeBackup(t, root, newTestBackupTree(t, 3, 2, 1, 2))

	// One listing at a time, in the order the units are named: p0 and p1 are
	// counted, p2 fails and the change stream is never listed.
	st := &faultyStore{store: &localStore{root: root}, failFiles: once(failingOn("/" + partP2))}
	s := newTestStreamer(t, st, WithConcurrency(1))

	collect(t, func(out chan<- Segment) error {
		return s.StreamAll(t.Context(), out, Handlers{})
	})

	stats := s.Stats()
	require.ErrorIs(t, stats.CountErr, errStorage, msgCountErr)
	assert.EqualValues(t, 4, stats.SegmentsCounted, msgSegmentsCounted)
	assert.EqualValues(t, 6, stats.SegmentsEstimate, "estimate")
}

// A count stopped by a canceled run, with no listing failing, is not taken for
// a count that got through.
func TestCountSegments_CanceledBeforeListing(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	writeBackup(t, root, newTestBackupTree(t, 3, 2, 0, 0))

	s := newTestStreamer(t, &localStore{root: root})

	units, _, err := s.restoredUnits(t.Context())
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	s.countSegments(ctx, units, newUnitCounts(units, false), false)

	stats := s.Stats()
	assert.True(t, stats.CountDone, msgCountDone)
	require.ErrorIs(t, stats.CountErr, context.Canceled, msgCountErr)
}

// A key with a dot segment makes a delimiter listing name a directory "..",
// which is not a partition: counting it would count the stream again.
func TestStreamSample_DotDirectoryIsNotAPartition(t *testing.T) {
	t.Parallel()

	const (
		partitions = 3
		perPart    = 2
	)

	b := newTestBackupTree(t, partitions, perPart, 0, 0)

	// path.Join would clean the key, so it is put as the storage holds it.
	b.files[queryDataPath()+"/../x.seg"] = segmentBody(8)

	s := newTestStreamer(t, &s3Store{client: newFakeBucket(b.files), bucket: testBucket})

	collect(t, func(out chan<- Segment) error {
		return s.StreamSample(t.Context(), 2, false, out, Handlers{})
	})

	assert.EqualValues(t, partitions*perPart, s.Stats().SegmentsCounted, msgSegmentsCounted)
}

// A directory read a batch at a time takes a slot for every batch, and holds
// none while its entries are handed over.
func TestLocalStore_ListPathsTakesASlotPerBatch(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	dir := filepath.Join(root, flatDir)
	require.NoError(t, os.MkdirAll(dir, 0o750))

	for i := range dirBatchSize + 1 {
		require.NoError(t, os.WriteFile(filepath.Join(dir, fmt.Sprintf("%05d.seg", i)), nil, 0o600))
	}

	limit := newLimiter(1)
	st := (&localStore{root: root}).limited(limit)

	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()

	handed := 0

	err := st.listPaths(ctx, flatDir, func(string) error {
		// The slot is free while the entries are handed over; taking it
		// leaves none for the next batch.
		if handed == 0 {
			require.NoError(t, limit.acquire(ctx), "slot held while handing over")
		}

		handed++

		return nil
	})
	require.ErrorIs(t, err, context.DeadlineExceeded, "next batch read without a slot")
	assert.Equal(t, dirBatchSize, handed, "entries handed over before the next batch")
}

// A run that ends before counting leaves the count over and failed, so its
// total is not taken for zero.
func TestStreaming_EndingBeforeCountingFailsTheCount(t *testing.T) {
	t.Parallel()

	b := newTestBackupTree(t, 2, 2, 0, 0)

	tests := []struct {
		name    string
		full    bool
		n       int
		fail    bool
		wantErr error
	}{
		{name: "full run failing to list the backup", full: true, fail: true, wantErr: errStorage},
		{name: "sample failing to list the backup", n: 2, fail: true, wantErr: errStorage},
		{name: "sample of nothing", wantErr: ErrNotCounted},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			s := newFaultyStreamer(t, b, func(st *faultyStore) {
				if tt.fail {
					st.failLevel = failingOn(namespacesDir)
				}
			})

			_ = drain(func(out chan<- Segment) error {
				return streamRun(t.Context(), s, tt.full, tt.n, out)
			})

			stats := s.Stats()
			assert.True(t, stats.CountDone, msgCountDone)
			require.ErrorIs(t, stats.CountErr, tt.wantErr, msgCountErr)
		})
	}
}

// A run starts from scratch: a count that failed in the run before leaves
// nothing behind.
func TestStreaming_RunAfterAFailedCount(t *testing.T) {
	t.Parallel()

	b := newTestBackupTree(t, 4, 3, 0, 0)

	s := newFaultyStreamer(t, b, func(st *faultyStore) {
		st.failFiles = once(failingOn("/" + partP0))
	})

	collect(t, func(out chan<- Segment) error {
		return s.StreamSample(t.Context(), 2, false, out, Handlers{})
	})
	require.Error(t, s.Stats().CountErr, msgCountErr)

	collect(t, func(out chan<- Segment) error {
		return s.StreamSample(t.Context(), 2, false, out, Handlers{})
	})

	stats := s.Stats()
	require.NoError(t, stats.CountErr, msgCountErr)
	assert.EqualValues(t, 12, stats.SegmentsCounted, msgSegmentsCounted)
}

// reset clears every field of the stats, so a run never starts from what the
// one before it left. Every field is filled first, which keeps a field added
// later from being left out of it unnoticed.
func TestStats_ResetClearsEveryField(t *testing.T) {
	t.Parallel()

	var st stats

	st.manifestIssues.Store(1)
	st.setCommit(&CommitRecord{Namespace: testNS}, true)
	st.addQueryManifest(testNS, 0)
	st.addChangeNode(testNS)
	st.setEmptyNamespaces([]string{testNS})
	st.setCounts([]*unitCount{{}})
	st.countFailed(errStorage)
	st.named.Store(true)
	st.countDone.Store(true)
	st.recordsPartial.Store(true)

	for _, n := range []*atomic.Int64{
		&st.namespaces, &st.manifestsFound, &st.manifestsRead, &st.manifestIssues, &st.segments,
		&st.superseded, &st.segmentsCounted, &st.dirsToCount, &st.dirsCounted,
		&st.baseRecords, &st.incrRecords, &st.unclassifiedRecords, &st.changeRecords,
	} {
		n.Store(1)
	}

	fields := reflect.ValueOf(&st).Elem()

	for i := range fields.NumField() {
		if name := fields.Type().Field(i).Name; name != "mu" {
			require.False(t, fields.Field(i).IsZero(), "field %s not filled", name)
		}
	}

	st.reset()

	for i := range fields.NumField() {
		assert.True(t, fields.Field(i).IsZero(), "field %s not cleared", fields.Type().Field(i).Name)
	}
}

// A directory missing by the time a walk gets to it holds nothing, and the
// directories next to it are still walked.
func TestLocalStore_MissingDirectoryDoesNotEndTheWalk(t *testing.T) {
	t.Parallel()

	const walked = "w"

	root := t.TempDir()

	for _, p := range []string{"a/x.seg", "b/y.seg", "c/z.seg"} {
		full := filepath.Join(root, walked, filepath.FromSlash(p))
		require.NoError(t, os.MkdirAll(filepath.Dir(full), 0o750))
		require.NoError(t, os.WriteFile(full, nil, 0o600))
	}

	var seen []string

	// The walk is sorted, so b goes missing after it was read and before it
	// is walked.
	err := (&localStore{root: root}).listFiles(t.Context(), walked, true, func(f file) error {
		if len(seen) == 0 {
			require.NoError(t, os.RemoveAll(filepath.Join(root, walked, "b")))
		}

		seen = append(seen, f.Path)

		return nil
	})
	require.NoError(t, err)

	assert.Equal(t, []string{walked + "/a/x.seg", walked + "/c/z.seg"}, seen)
}

// A key with dot segments names, once cleaned, a directory outside of its
// partition. It is counted, but no directory outside of the partition is kept,
// so the run never looks into another backup.
func TestSegmentsByDir_KeepsNothingOutsideThePartition(t *testing.T) {
	t.Parallel()

	b := newTestBackupTree(t, 1, 2, 0, 0)

	// path.Join would clean the key, so it is put as the storage holds it.
	b.files[queryDataPath(partP0)+"/../../../../other/x.seg"] = segmentBody(8)

	s := newTestStreamer(t, &s3Store{client: newFakeBucket(b.files), bucket: testBucket})
	u := &unit{root: path.Join(testBackupID, namespacesDir, testNS, string(QueryStream)), partitions: []string{partP0}}

	segments, dirs, err := s.segmentsByDir(t.Context(), u, partP0, true)
	require.NoError(t, err)

	assert.EqualValues(t, 3, segments, msgSegmentsCounted)
	require.Len(t, dirs, 1, "directories kept")
	assert.Equal(t, 2, dirs[u.partition(partP0)].count, "segments of the partition")
}

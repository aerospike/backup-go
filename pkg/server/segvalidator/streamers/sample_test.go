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
	"fmt"
	"path"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	// testSampleNode is the node of the change stream the sampling tests write.
	testSampleNode = "BB951D8A16DC7B1"
	// msgSampleSize is the message of a sample of the wrong size.
	msgSampleSize = "sampled segments: %v"
)

// sampleBackup is a backup of one namespace whose query stream partitions
// record the given numbers of segments, with a change stream node recording
// node of them when node is above zero. A stream listed in withoutManifests
// has its manifests removed, so it is sampled from its data.
func sampleBackup(t *testing.T, partitions []int, node int, withoutManifests ...Stream) *testBackup {
	t.Helper()

	b := newTestBackup(testBackupID)

	for p, segments := range partitions {
		b.queryPartition(p, segments)
	}

	if node > 0 {
		b.changeNode(testSampleNode, node)
	}

	for _, stream := range withoutManifests {
		switch stream {
		case QueryStream:
			for p := range partitions {
				b.remove(b.manifestPath(p))
			}
		case ChangeStream:
			b.remove(path.Join(b.id, namespacesDir, testNS, string(ChangeStream), testSampleNode, manifestDir,
				testNodeManifest))
		}
	}

	return b
}

// A sample holds as many segments as asked for, or every segment the backup
// holds when it holds fewer, however unevenly they are spread over the
// partitions and streams: what one of them cannot give is taken from the
// others.
func TestStreamSample_SampleSize(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name             string
		partitions       []int
		node             int
		withoutManifests []Stream
		n                int
		want             int
	}{
		{
			name:       "small partition next to a large one",
			partitions: []int{1, 50},
			n:          10,
			want:       10,
		},
		{
			name:       "many small partitions next to a large one",
			partitions: []int{1, 1, 1, 1, 1, 1, 1, 40},
			n:          20,
			want:       20,
		},
		{
			name:       "small change stream next to a large query stream",
			partitions: []int{50},
			node:       1,
			n:          10,
			want:       10,
		},
		{
			name:       "sample larger than the backup",
			partitions: []int{1, 3},
			node:       2,
			n:          100,
			want:       6,
		},
		{
			name:             "stream without manifests short of its share",
			partitions:       []int{1},
			node:             50,
			withoutManifests: []Stream{QueryStream},
			n:                10,
			want:             10,
		},
		{
			name:             "stream without manifests making up for a short one",
			partitions:       []int{50},
			node:             1,
			withoutManifests: []Stream{QueryStream},
			n:                10,
			want:             10,
		},
		{
			// A partition of the data short of its share leaves the rest to
			// the other partitions of the stream.
			name:             "stream without manifests with a short partition",
			partitions:       []int{1, 50},
			withoutManifests: []Stream{QueryStream},
			n:                10,
			want:             10,
		},
		{
			// Either stream may be sampled first; the one that runs short
			// is made up for by the other, whichever it is.
			name:             "streams without manifests, the change stream short",
			partitions:       []int{50},
			node:             1,
			withoutManifests: []Stream{QueryStream, ChangeStream},
			n:                10,
			want:             10,
		},
		{
			name:             "streams without manifests, the query stream short",
			partitions:       []int{1},
			node:             50,
			withoutManifests: []Stream{QueryStream, ChangeStream},
			n:                10,
			want:             10,
		},
		{
			name:             "sample larger than a backup with a stream without manifests",
			partitions:       []int{2, 2},
			node:             3,
			withoutManifests: []Stream{QueryStream},
			n:                100,
			want:             7,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := sampleBackup(t, tt.partitions, tt.node, tt.withoutManifests...)

			for _, tc := range storesOf(t, b) {
				t.Run(tc.name, func(t *testing.T) {
					t.Parallel()

					s := newTestStreamer(t, tc.store)

					segments := collect(t, func(out chan<- Segment) error {
						return s.StreamSample(t.Context(), tt.n, false, out, Handlers{})
					})

					got := paths(segments)
					require.Len(t, got, tt.want, msgSampleSize, got)
					assert.Len(t, uniqueStrings(got), tt.want, "sample holds a segment twice: %v", got)
					assert.EqualValues(t, tt.want, s.Stats().Segments, "Stats().Segments")

					for _, seg := range segments {
						assert.Contains(t, b.files, seg.Path, msgNotInBackup)
					}
				})
			}
		})
	}
}

// A segment two manifests record takes one place of the sample.
func TestStreamSample_SegmentRecordedTwice(t *testing.T) {
	t.Parallel()

	const segments = 3

	b := newTestBackupTree(t, 2, segments, 0, 0)

	// A second manifest of the first partition records its segments too.
	first := path.Dir(b.manifestPath(0)) + "/"
	recorded := make([]testSegment, 0, segments)

	for _, p := range b.recorded {
		if strings.Contains(p, "/"+partitionDirPrefix+"0/") {
			recorded = append(recorded, testSegment{name: p, size: int64(len(b.files[p]))})
		}
	}

	require.Len(t, recorded, segments)
	b.put(first+fmt.Sprintf(testManifestName, 0, 1), testManifest(0, recorded))

	for _, tc := range storesOf(t, b) {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			s := newTestStreamer(t, tc.store)

			got := paths(collect(t, func(out chan<- Segment) error {
				return s.StreamSample(t.Context(), 100, false, out, Handlers{})
			}))

			assert.Len(t, uniqueStrings(got), len(got), "sample holds a segment twice: %v", got)
			assert.Len(t, got, 2*segments, msgSampleSize, got)
		})
	}
}

// A sampled run downloads every manifest a restore reads once, and nothing
// else, and lists every manifest directory once: the sample is drawn out of
// the pass counting the records.
func TestStreamSample_ReadsEveryManifestOnce(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		partitions int
		segments   int
		nodes      int
		n          int
	}{
		{name: "sample smaller than the backup", partitions: 8, segments: 5, nodes: 2, n: 6},
		{name: "sample larger than the backup", partitions: 3, segments: 2, nodes: 1, n: 100},
		{name: "sample of one", partitions: 4, segments: 4, nodes: 0, n: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := newTestBackupTree(t, tt.partitions, tt.segments, tt.nodes, 1)

			for _, tc := range storesOf(t, b) {
				t.Run(tc.name, func(t *testing.T) {
					t.Parallel()

					s := newTestStreamer(t, tc.store, WithConcurrency(4))

					collect(t, func(out chan<- Segment) error {
						return s.StreamSample(t.Context(), tt.n, false, out, Handlers{})
					})

					stats := s.Stats()
					require.EqualValues(t, tt.partitions+tt.nodes, stats.ManifestsFound, "manifests found")
					assert.Equal(t, stats.ManifestsFound, tc.store.opened.Load(), "downloads, want every manifest once")

					var distinct int64

					tc.store.openedPaths.Range(func(key, _ any) bool {
						storagePath, ok := key.(string)
						assert.True(t, ok && isManifest(storagePath), "downloaded %v, want only manifests", key)

						distinct++

						return true
					})
					assert.Equal(t, stats.ManifestsFound, distinct, "manifests downloaded")

					listed := make(map[string]int)

					for _, dir := range tc.store.listings() {
						if path.Base(dir) == manifestDir {
							listed[dir]++
						}
					}

					// One query stream, and one change stream per node.
					assert.Len(t, listed, 1+tt.nodes, "manifest directories listed: %v", listed)

					for dir, times := range listed {
						assert.Equal(t, 1, times, "listings of %s", dir)
					}
				})
			}
		})
	}
}

// The same seed draws the same sample, whatever order concurrent reads of the
// manifests happen to finish in, and another seed draws another one.
func TestStreamSample_SameSeedSameSample(t *testing.T) {
	t.Parallel()

	const (
		runs = 4
		n    = 12
	)

	b := newTestBackupTree(t, 40, 5, 3, 6)

	tests := []struct {
		name        string
		concurrency int
	}{
		{name: "sequential", concurrency: 1},
		{name: "concurrent", concurrency: 4},
		{name: "wide", concurrency: 32},
	}

	for _, tc := range storesOf(t, b) {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			sample := func(seed uint64, concurrency int) []string {
				s := newTestStreamer(t, tc.store, WithSeed(seed), WithConcurrency(concurrency))

				segments := collect(t, func(out chan<- Segment) error {
					return s.StreamSample(t.Context(), n, false, out, Handlers{})
				})

				got := paths(segments)
				require.Len(t, got, n, msgSampleSize, got)

				return got
			}

			want := sample(7, 1)

			for _, tt := range tests {
				for run := range runs {
					assert.Equal(t, want, sample(7, tt.concurrency), "%s run %d", tt.name, run)
				}
			}

			assert.NotEqual(t, want, sample(8, 4), "another seed drew the same sample")
		})
	}
}

// What a unit cannot give is handed to the units with spare segments, as
// evenly as they have them, and what none of them has is returned.
func TestRedistribute(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		given     []int
		spare     []int
		short     int
		wantGiven []int
		wantShort int
	}{
		{name: "nothing short", given: []int{1, 2}, spare: []int{3, 3}, short: 0, wantGiven: []int{1, 2}, wantShort: 0},
		{name: "even split", given: []int{1, 1}, spare: []int{5, 5}, short: 4, wantGiven: []int{3, 3}, wantShort: 0},
		{name: "one unit out", given: []int{1, 1}, spare: []int{1, 9}, short: 6, wantGiven: []int{2, 6}, wantShort: 0},
		{name: "not enough", given: []int{1, 1}, spare: []int{1, 2}, short: 6, wantGiven: []int{2, 3}, wantShort: 3},
		{name: "no spare", given: []int{1}, spare: []int{0}, short: 2, wantGiven: []int{1}, wantShort: 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := redistribute(tt.given, tt.spare, tt.short)

			assert.Equal(t, tt.wantShort, got, "short")
			assert.Equal(t, tt.wantGiven, tt.given, "given")
		})
	}
}

// A priority depends on the seed and the path alone.
func TestSegmentPriority(t *testing.T) {
	t.Parallel()

	const segmentPath = "a/b/c.seg"

	priority := segmentPriority(1, segmentPath)

	assert.Equal(t, priority, segmentPriority(1, segmentPath), "same seed and path")
	assert.NotEqual(t, priority, segmentPriority(2, segmentPath), "another seed")
	assert.NotEqual(t, priority, segmentPriority(1, segmentPath+"x"), "another path")
}

// uniqueStrings are the distinct values of s.
func uniqueStrings(s []string) map[string]struct{} {
	unique := make(map[string]struct{}, len(s))
	for _, v := range s {
		unique[v] = struct{}{}
	}

	return unique
}

// A sample of the segments the manifests record only leaves a stream whose
// manifests record no segment out, and asks its share of the streams whose
// manifests do; otherwise such a stream is sampled from its data.
func TestStreamSample_RecordedOnly(t *testing.T) {
	t.Parallel()

	const (
		sampleSize = 10
		node       = "BB951D8A16DC700"
	)

	b := newTestBackupTree(t, 3, 10, 1, 30)
	b.remove(path.Join(testBackupID, namespacesDir, testNS, string(ChangeStream), node, manifestDir, testNodeManifest))

	tests := []struct {
		name           string
		recordedOnly   bool
		wantUnrecorded bool
	}{
		{name: "data sampled", wantUnrecorded: true},
		{name: "recorded only", recordedOnly: true},
	}

	for _, tt := range tests {
		for _, tc := range storesOf(t, b) {
			t.Run(tt.name+"/"+tc.name, func(t *testing.T) {
				t.Parallel()

				s := newTestStreamer(t, tc.store)

				segments := collect(t, func(out chan<- Segment) error {
					return s.StreamSample(t.Context(), sampleSize, tt.recordedOnly, out, Handlers{})
				})

				var unrecorded int

				for _, seg := range segments {
					if seg.Manifest == "" {
						unrecorded++
					}
				}

				assert.Len(t, segments, sampleSize, msgSampleSize, paths(segments))
				assert.Equal(t, tt.wantUnrecorded, unrecorded > 0, "segments no manifest records: %d", unrecorded)
			})
		}
	}
}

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
	"encoding/json"
	"path"
	"sync"
	"testing"

	"github.com/aerospike/backup-go/errclass"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	// testNodeManifest is the name changeNode gives the manifest of a node.
	testNodeManifest = "0-0000181275309.json"
	// testChangeRecords is the num_records a test change stream manifest
	// records.
	testChangeRecords = 500
	// msgManifestRecords names what a run counted from the manifests.
	msgManifestRecords = "records of the manifests"
)

// changeManifestPath is where changeNode writes the manifest of testNode.
func (b *testBackup) changeManifestPath() string {
	return path.Join(b.id, namespacesDir, testNS, string(ChangeStream), testNode, manifestDir, testNodeManifest)
}

// withChangeRecords rewrites the change stream manifest of testNode to record
// records as its num_records, nil for none. The keys are written sorted, which
// puts the count before the segments, where the server writes it.
func withChangeRecords(t *testing.T, b *testBackup, records any) {
	t.Helper()

	var m map[string]any

	require.NoError(t, json.Unmarshal(b.files[b.changeManifestPath()], &m))

	m["num_records"] = records

	body, err := json.Marshal(m)
	require.NoError(t, err)

	b.put(b.changeManifestPath(), body)
}

// withRecordCount rewrites the manifest of a query stream partition to record
// records as the record count of its first segment.
func withRecordCount(t *testing.T, b *testBackup, partition int, records int64) {
	t.Helper()

	var m map[string]any

	require.NoError(t, json.Unmarshal(b.files[b.manifestPath(partition)], &m))

	segments, ok := m[manifestSegmentsKey].([]any)
	require.True(t, ok, "segments of the manifest")

	first, ok := segments[0].(map[string]any)
	require.True(t, ok, "first segment of the manifest")

	first["record_count"] = records

	body, err := json.Marshal(m)
	require.NoError(t, err)

	b.put(b.manifestPath(partition), body)
}

func TestStreaming_ManifestRecords(t *testing.T) {
	t.Parallel()

	const (
		partitions           = 3
		segmentsPerPartition = 3
		segmentsPerNode      = 2
		// sample is small, so that a sampled run reads few of the manifests
		// to draw its sample, and has to read the others to count them.
		sample = 1
		// querySegments is the number of segments of the query stream.
		querySegments = partitions * segmentsPerPartition
	)

	// backupOf builds a backup of both streams, whose change stream manifest
	// records testChangeRecords, and lets change break or complete it.
	backupOf := func(change func(t *testing.T, b *testBackup)) func(t *testing.T) *testBackup {
		return func(t *testing.T) *testBackup {
			t.Helper()

			b := newTestBackupTree(t, partitions, segmentsPerPartition, 0, 0)
			b.changeNode(testNode, segmentsPerNode)
			withChangeRecords(t, b, testChangeRecords)

			if change != nil {
				change(t, b)
			}

			return b
		}
	}

	tests := []struct {
		name        string
		giveBackup  func(t *testing.T) *testBackup
		want        ManifestRecords
		wantPartial bool
	}{
		{
			name: "both streams",
			giveBackup: backupOf(func(t *testing.T, b *testBackup) {
				t.Helper()
				// The last segment of partition 0 is its incremental round,
				// partition 1 has none, and partition 2 records no count.
				withIncrRecords(t, b, 0, testRecordCount)
				withIncrRecords(t, b, 1, 0)
			}),
			want: ManifestRecords{
				BaseRound:        (segmentsPerPartition*2 - 1) * testRecordCount,
				IncrementalRound: testRecordCount,
				Unclassified:     segmentsPerPartition * testRecordCount,
				ChangeStream:     testChangeRecords,
			},
		},
		{
			name: "change stream manifest without num_records",
			giveBackup: backupOf(func(t *testing.T, b *testBackup) {
				t.Helper()
				withChangeRecords(t, b, nil)
			}),
			want:        ManifestRecords{Unclassified: querySegments * testRecordCount},
			wantPartial: true,
		},
		{
			name: "change stream manifest with a negative num_records",
			giveBackup: backupOf(func(t *testing.T, b *testBackup) {
				t.Helper()
				withChangeRecords(t, b, -1)
			}),
			want:        ManifestRecords{Unclassified: querySegments * testRecordCount},
			wantPartial: true,
		},
		{
			// A segment always holds a record, so the count of the segment is
			// not one the manifest records, and is left out.
			name: "negative record count of a segment",
			giveBackup: backupOf(func(t *testing.T, b *testBackup) {
				t.Helper()
				withRecordCount(t, b, 1, -1)
			}),
			want: ManifestRecords{
				Unclassified: (querySegments - 1) * testRecordCount,
				ChangeStream: testChangeRecords,
			},
			wantPartial: true,
		},
		{
			name: "zero record count of a segment",
			giveBackup: backupOf(func(t *testing.T, b *testBackup) {
				t.Helper()
				withRecordCount(t, b, 1, 0)
			}),
			want: ManifestRecords{
				Unclassified: (querySegments - 1) * testRecordCount,
				ChangeStream: testChangeRecords,
			},
			wantPartial: true,
		},
		{
			name: "largest record count a segment can hold",
			giveBackup: backupOf(func(t *testing.T, b *testBackup) {
				t.Helper()
				withRecordCount(t, b, 2, maxSegmentRecords)
			}),
			want: ManifestRecords{
				Unclassified: (querySegments-1)*testRecordCount + maxSegmentRecords,
				ChangeStream: testChangeRecords,
			},
		},
		{
			name: "largest change stream count its segments can hold",
			giveBackup: backupOf(func(t *testing.T, b *testBackup) {
				t.Helper()
				withChangeRecords(t, b, segmentsPerNode*maxSegmentRecords)
			}),
			want: ManifestRecords{
				Unclassified: querySegments * testRecordCount,
				ChangeStream: segmentsPerNode * maxSegmentRecords,
			},
		},
		{
			// No segment holds more records than it has bytes.
			name: "record count no segment can hold",
			giveBackup: backupOf(func(t *testing.T, b *testBackup) {
				t.Helper()
				withRecordCount(t, b, 1, maxSegmentRecords+1)
			}),
			want: ManifestRecords{
				Unclassified: (querySegments - 1) * testRecordCount,
				ChangeStream: testChangeRecords,
			},
			wantPartial: true,
		},
		{
			name: "change stream count its segments cannot hold",
			giveBackup: backupOf(func(t *testing.T, b *testBackup) {
				t.Helper()
				withChangeRecords(t, b, segmentsPerNode*maxSegmentRecords+1)
			}),
			want:        ManifestRecords{Unclassified: querySegments * testRecordCount},
			wantPartial: true,
		},
		{
			name: "unreadable manifest",
			giveBackup: backupOf(func(_ *testing.T, b *testBackup) {
				b.put(b.manifestPath(1), []byte(`{"segments":[`))
			}),
			want: ManifestRecords{
				Unclassified: (partitions - 1) * segmentsPerPartition * testRecordCount,
				ChangeStream: testChangeRecords,
			},
			wantPartial: true,
		},
		{
			// A manifest the server does not restore from is not part of the
			// records of the backup, and leaves nothing short.
			name: "manifest the server skips",
			giveBackup: backupOf(func(_ *testing.T, b *testBackup) {
				body := b.files[b.manifestPath(1)]
				b.remove(b.manifestPath(1))
				b.put(path.Join(path.Dir(b.manifestPath(1)), "skipped.json"), body)
			}),
			want: ManifestRecords{
				Unclassified: (partitions - 1) * segmentsPerPartition * testRecordCount,
				ChangeStream: testChangeRecords,
			},
		},
		{
			// The segments of a stream no manifest records hold records no
			// manifest counts.
			name: "stream without manifests",
			giveBackup: backupOf(func(_ *testing.T, b *testBackup) {
				for p := range partitions {
					b.remove(b.manifestPath(p))
				}
			}),
			want:        ManifestRecords{ChangeStream: testChangeRecords},
			wantPartial: true,
		},
		{
			// A namespace that held no records is backed up into manifests
			// recording nothing, and has nothing to count.
			name: "stream that recorded nothing",
			giveBackup: func(t *testing.T) *testBackup {
				t.Helper()

				b := newTestBackupTree(t, 0, 0, 0, 0)
				for p := range partitions {
					b.queryPartition(p, 0)
				}

				return b
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := tt.giveBackup(t)

			for _, sc := range storesOf(t, b) {
				for runName, run := range streamRuns(t.Context(), sample) {
					t.Run(sc.name+"/"+runName, func(t *testing.T) {
						t.Parallel()

						s := newTestStreamer(t, sc.store)

						collect(t, func(out chan<- Segment) error { return run(s, out) })

						stats := s.Stats()

						assert.Equal(t, tt.want, stats.ManifestRecords, msgManifestRecords)
						assert.Equal(t, tt.wantPartial, stats.ManifestRecordsPartial, msgManifestRecords)
					})
				}
			}
		})
	}
}

func TestManifestRecords_Total(t *testing.T) {
	t.Parallel()

	r := ManifestRecords{BaseRound: 1, IncrementalRound: 2, Unclassified: 4, ChangeStream: 8}

	assert.EqualValues(t, 15, r.Total())
}

// A run over every segment hands over every change stream manifest it reads
// whole, with what the whole of it records; a sample hands over none.
func TestStreaming_ChangeManifestsAreHandedOver(t *testing.T) {
	t.Parallel()

	const segmentsPerNode = 3

	tests := []struct {
		name        string
		giveRecords any
		wantRecords *int64
	}{
		{name: "count recorded", giveRecords: testChangeRecords, wantRecords: new(int64(testChangeRecords))},
		{name: "count of zero recorded", giveRecords: 0, wantRecords: new(int64(0))},
		{name: "no count recorded", giveRecords: nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := newTestBackupTree(t, 1, 1, 0, 0)
			b.changeNode(testNode, segmentsPerNode)
			withChangeRecords(t, b, tt.giveRecords)

			for _, sc := range storesOf(t, b) {
				for runName, sample := range map[string]bool{"all": false, "sample": true} {
					t.Run(sc.name+"/"+runName, func(t *testing.T) {
						t.Parallel()

						s := newTestStreamer(t, sc.store)

						var (
							mu  sync.Mutex
							got []ChangeManifest
						)

						handlers := Handlers{ChangeManifest: func(m *ChangeManifest) error {
							mu.Lock()
							defer mu.Unlock()

							got = append(got, *m)

							return nil
						}}

						collect(t, func(out chan<- Segment) error {
							if sample {
								return s.StreamSample(t.Context(), segmentsPerNode+1, false, out, handlers)
							}

							return s.StreamAll(t.Context(), out, handlers)
						})

						if sample {
							assert.Empty(t, got, "change stream manifests handed over by a sample")

							return
						}

						require.Len(t, got, 1)
						assert.Equal(t, ChangeManifest{
							Namespace: testNS,
							Path:      b.changeManifestPath(),
							Records:   tt.wantRecords,
							Segments:  segmentsPerNode,
						}, got[0])
					})
				}
			}
		})
	}
}

// countedUnits are the counts of the segments of units once they are over, every
// directory listed empty. A run counts them alongside the records, which a
// test calling countManifestRecords alone stands in for.
func countedUnits(units []unit) []*unitCount {
	counts := newUnitCounts(units, false)

	for i, uc := range counts {
		for range units[i].partitions {
			uc.add(0, nil)
		}
	}

	return counts
}

// A storage failing to list or serve a manifest while the records are counted
// stops the count with its error, as it stops a run over every segment: the
// backup cannot be read, and the issues of what was not read would go
// unreported.
func TestCountManifestRecords_StorageFailureStopsTheCount(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		fault func(b *testBackup) func(*faultyStore)
	}{
		{
			name: "download",
			fault: func(b *testBackup) func(*faultyStore) {
				return func(st *faultyStore) { st.failOpen = failingOn(path.Base(b.manifestPath(1))) }
			},
		},
		{
			name: "listing",
			fault: func(*testBackup) func(*faultyStore) {
				return func(st *faultyStore) { st.failFiles = failingOn("/" + manifestDir) }
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := newTestBackupTree(t, 3, 2, 0, 0)
			b.changeNode(testNode, 2)

			s := newFaultyStreamer(t, b, tt.fault(b))

			units, _, err := s.restoredUnits(t.Context())
			require.NoError(t, err)

			err = s.countManifestRecords(t.Context(), units, countedUnits(units), nil)
			require.ErrorIs(t, err, errStorage)
		})
	}
}

// A sampled run fails on a storage that fails to serve a manifest, rather than
// passing over what it could not read.
func TestStreamSample_StorageFailureFailsTheRun(t *testing.T) {
	t.Parallel()

	b := newTestBackupTree(t, 4, 2, 0, 0)

	s := newFaultyStreamer(t, b, func(st *faultyStore) {
		st.failOpen = failingOn(path.Base(b.manifestPath(2)))
	})

	err := drain(func(out chan<- Segment) error { return s.StreamSample(t.Context(), 1, false, out, Handlers{}) })
	require.ErrorIs(t, err, errStorage)
}

// A canceled run is canceled, whatever the count of the records got to.
func TestCountManifestRecords_Canceled(t *testing.T) {
	t.Parallel()

	b := newTestBackupTree(t, 3, 2, 0, 0)
	s := newFaultyStreamer(t, b, func(*faultyStore) {})

	units, _, err := s.restoredUnits(t.Context())
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	require.ErrorIs(t, s.countManifestRecords(ctx, units, countedUnits(units), nil), context.Canceled)
}

// A unit whose manifests record no segment may hold segments no manifest
// counts. When the count of its segments failed on it, what it holds is not
// known: the storage failed to list it, and the count fails with that. When the
// count gave up on it for a listing of another unit failing, what it holds is
// not known either, but the storage did not refuse it: the records are short.
func TestCountManifestRecords_UncountedUnit(t *testing.T) {
	t.Parallel()

	b := newTestBackupTree(t, 0, 0, 0, 0)
	b.queryPartition(0, 0)

	tests := []struct {
		name string
		// giveCounts are the counts of the units, over before the records
		// are counted, as they are in a run.
		giveCounts  func(units []unit) []*unitCount
		wantErr     error
		wantPartial bool
	}{
		{name: "counted, holds nothing", giveCounts: countedUnits},
		{
			name: "listing of the unit failed",
			giveCounts: func(units []unit) []*unitCount {
				counts := newUnitCounts(units, false)
				for _, uc := range counts {
					uc.fail(errStorage)
					uc.giveUp()
				}

				return counts
			},
			wantErr: errclass.ErrStorage,
		},
		{
			name: "count gave up for another unit failing",
			giveCounts: func(units []unit) []*unitCount {
				counts := newUnitCounts(units, false)
				for _, uc := range counts {
					uc.giveUp()
				}

				return counts
			},
			wantPartial: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			s := newFaultyStreamer(t, b, func(*faultyStore) {})

			units, _, err := s.restoredUnits(t.Context())
			require.NoError(t, err)

			err = s.countManifestRecords(t.Context(), units, tt.giveCounts(units), nil)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				require.ErrorIs(t, err, errStorage)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantPartial, s.Stats().ManifestRecordsPartial, msgManifestRecords)
		})
	}
}

// A sampled run fails when the storage fails to list the data of a stream whose
// manifests record no segment, as what the stream holds cannot be told.
func TestStreamSample_CountFailureOnAStreamWithoutRecordedSegmentsFailsTheRun(t *testing.T) {
	t.Parallel()

	b := newTestBackupTree(t, 2, 1, 0, 0)
	b.changeNode(testNode, 0)
	b.put(path.Join(testBackupID, namespacesDir, testNS, string(ChangeStream), testNode, dataDir, "x.seg"),
		segmentBody(16))

	s := newFaultyStreamer(t, b, func(st *faultyStore) {
		st.failFiles = failingOn(path.Join(string(ChangeStream), testNode, dataDir))
	})

	err := drain(func(out chan<- Segment) error { return s.StreamSample(t.Context(), 1, false, out, Handlers{}) })
	require.ErrorIs(t, err, errclass.ErrStorage)
	require.ErrorIs(t, err, errStorage)
}

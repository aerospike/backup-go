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
	"encoding/json"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// splitRounds runs a roundSplitter over segments holding records each, and
// returns the round every one of them was passed on with, in the order pushed.
func splitRounds(t *testing.T, incr *int64, records []int64, complete bool) []Round {
	t.Helper()

	rounds := make([]Round, len(records))
	emitted := make([]bool, len(records))

	s := newRoundSplitter(incr, func(i int, round Round) error {
		require.False(t, emitted[i], "segment %d passed on twice", i)

		emitted[i] = true
		rounds[i] = round

		return nil
	})

	for i, n := range records {
		require.NoError(t, s.push(i, n))
	}

	require.NoError(t, s.finish(complete))

	for i, ok := range emitted {
		require.True(t, ok, "segment %d never passed on", i)
	}

	return rounds
}

// repeatRound is n times round.
func repeatRound(round Round, n int) []Round {
	rounds := make([]Round, n)
	for i := range rounds {
		rounds[i] = round
	}

	return rounds
}

func TestRoundSplitter(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		giveIncr     *int64
		giveRecords  []int64
		giveComplete bool
		want         []Round
	}{
		{
			name:         "base round then incremental round",
			giveIncr:     new(int64(10)),
			giveRecords:  []int64{10, 20, 4, 6},
			giveComplete: true,
			want:         []Round{RoundBase, RoundBase, RoundIncremental, RoundIncremental},
		},
		{
			name:         "no incremental round",
			giveIncr:     new(int64(0)),
			giveRecords:  []int64{10, 20},
			giveComplete: true,
			want:         []Round{RoundBase, RoundBase},
		},
		{
			name:         "incremental round only",
			giveIncr:     new(int64(30)),
			giveRecords:  []int64{10, 20},
			giveComplete: true,
			want:         []Round{RoundIncremental, RoundIncremental},
		},
		{
			name:         "manifest records no incremental count",
			giveRecords:  []int64{10, 20},
			giveComplete: true,
			want:         []Round{RoundUnknown, RoundUnknown},
		},
		{
			name:         "negative incremental count",
			giveIncr:     new(int64(-1)),
			giveRecords:  []int64{10},
			giveComplete: true,
			want:         []Round{RoundUnknown},
		},
		{
			name:         "rounds meet inside a segment",
			giveIncr:     new(int64(5)),
			giveRecords:  []int64{10, 20},
			giveComplete: true,
			want:         []Round{RoundBase, RoundUnknown},
		},
		{
			name:         "tail holds fewer records than the count",
			giveIncr:     new(int64(50)),
			giveRecords:  []int64{10, 20},
			giveComplete: true,
			want:         []Round{RoundUnknown, RoundUnknown},
		},
		{
			name:         "segment recording no records",
			giveIncr:     new(int64(5)),
			giveRecords:  []int64{10, 20, 0, 5},
			giveComplete: true,
			want:         []Round{RoundBase, RoundUnknown, RoundUnknown, RoundUnknown},
		},
		{
			name:         "manifest broken off halfway",
			giveIncr:     new(int64(5)),
			giveRecords:  []int64{10, 5},
			giveComplete: false,
			want:         []Round{RoundBase, RoundUnknown},
		},
		{
			name:         "incremental round longer than what is held",
			giveIncr:     new(int64(maxHeldSegments + 2)),
			giveRecords:  append([]int64{7}, repeatRecords(maxHeldSegments+2)...),
			giveComplete: true,
			want: append(repeatRound(RoundUnknown, 3),
				repeatRound(RoundIncremental, maxHeldSegments)...),
		},
		{
			name:         "segments dropped from the hold that were in the base round",
			giveIncr:     new(int64(1)),
			giveRecords:  append(repeatRecords(maxHeldSegments+1), 1),
			giveComplete: true,
			want: append(repeatRound(RoundBase, maxHeldSegments+1),
				RoundIncremental),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := splitRounds(t, tt.giveIncr, tt.giveRecords, tt.giveComplete)
			assert.Equal(t, tt.want, got)
		})
	}
}

// repeatRecords is n segments of one record each.
func repeatRecords(n int) []int64 {
	records := make([]int64, n)
	for i := range records {
		records[i] = 1
	}

	return records
}

func TestRoundSplitter_EmitFailureIsReturned(t *testing.T) {
	t.Parallel()

	errEmit := errors.New("emit failed")

	s := newRoundSplitter(new(int64(0)), func(int, Round) error { return errEmit })

	require.ErrorIs(t, s.push(0, 1), errEmit)
}

func TestRound_String(t *testing.T) {
	t.Parallel()

	assert.Equal(t, "base", RoundBase.String())
	assert.Equal(t, "incremental", RoundIncremental.String())
	assert.Equal(t, "unknown", RoundUnknown.String())
}

// withIncrRecords rewrites the manifest of a query stream partition to record
// incr as the count of its incremental round.
func withIncrRecords(t *testing.T, b *testBackup, partition int, incr int64) {
	t.Helper()

	var m map[string]any

	require.NoError(t, json.Unmarshal(b.files[b.manifestPath(partition)], &m))

	// The keys are written sorted, which puts the count before the segments,
	// where the server writes it.
	m["num_incr_records"] = incr

	body, err := json.Marshal(m)
	require.NoError(t, err)

	b.put(b.manifestPath(partition), body)
}

func TestStreaming_SegmentsCarryTheirRound(t *testing.T) {
	t.Parallel()

	const (
		segmentsPerPartition = 3
		sampleEverything     = 100
	)

	tests := []struct {
		name     string
		giveIncr *int64
		want     []Round
	}{
		{
			name:     "last segment in the incremental round",
			giveIncr: new(int64(testRecordCount)),
			want:     []Round{RoundBase, RoundBase, RoundIncremental},
		},
		{
			name:     "no incremental round",
			giveIncr: new(int64(0)),
			want:     []Round{RoundBase, RoundBase, RoundBase},
		},
		{
			name: "manifest records no incremental count",
			want: []Round{RoundUnknown, RoundUnknown, RoundUnknown},
		},
		{
			name:     "count the segments do not add up to",
			giveIncr: new(int64(testRecordCount + 1)),
			want:     []Round{RoundBase, RoundUnknown, RoundUnknown},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := newTestBackup(testBackupID)
			b.queryPartition(testNS, 0, segmentsPerPartition)

			if tt.giveIncr != nil {
				withIncrRecords(t, b, 0, *tt.giveIncr)
			}

			want := make(map[string]Round, len(b.recorded))
			for i, p := range b.recorded {
				want[p] = tt.want[i]
			}

			for _, sc := range storesOf(t, b) {
				// The sample is large enough to pick every segment.
				for runName, run := range streamRuns(t.Context(), sampleEverything) {
					t.Run(sc.name+"/"+runName, func(t *testing.T) {
						s := newTestStreamer(t, sc.store)

						got := make(map[string]Round, len(want))

						for _, seg := range collect(t, func(out chan<- Segment) error { return run(s, out) }) {
							got[seg.Path] = seg.Round
						}

						assert.Equal(t, want, got)
					})
				}
			}
		})
	}
}

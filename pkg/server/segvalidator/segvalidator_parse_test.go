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

package segvalidator

import (
	"fmt"
	"hash/crc32"
	"io"
	"strings"
	"testing"

	"github.com/aerospike/backup-go/pkg/server/segvalidator/models"
	"github.com/aerospike/backup-go/pkg/server/segvalidator/streamers"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	// msgOpened is the number of segments a run downloaded.
	msgOpened = "downloaded segments"
	// msgManifestIssues is the failure of a run reporting the wrong manifest
	// issues.
	msgManifestIssues = "manifest issues: %+v"
	// msgSkippedSegments is the number of segments a run skipped.
	msgSkippedSegments = "skipped segments"
	// msgSegmentsParsed is whether a run parsed its segments.
	msgSegmentsParsed = "segments parsed"
	// msgRecordsRead is the number of records a run read out of segments.
	msgRecordsRead = "records read"
)

// checksumOf is the CRC-32C a manifest records for payload.
func checksumOf(payload []byte) string {
	return fmt.Sprintf("%08x", crc32.Checksum(payload, castagnoliTable))
}

func TestSegValidator_WithoutParsing(t *testing.T) {
	t.Parallel()

	const segments = 3

	tests := []struct {
		name string
		// giveStreamer completes a streamer of segments copies of the segment
		// fixture.
		giveStreamer func(t *testing.T, s *stubStreamer)
		// wantErr is the failure every checked segment is reported with, nil
		// for none.
		wantErr     error
		wantChecked int64
		wantSkipped int64
		wantOpened  int64
		// wantUnrecorded is the number of segments reported as unrecorded.
		wantUnrecorded int64
	}{
		{
			name: "segments matching their manifest",
			giveStreamer: func(_ *testing.T, s *stubStreamer) {
				s.recordedChecksum = fixtureSegmentCRC32C
			},
			wantChecked: segments,
			wantOpened:  segments,
		},
		{
			// A segment that does not parse, but holds the bytes the manifest
			// recorded, is only found by parsing it.
			name: "broken record not parsed",
			giveStreamer: func(t *testing.T, s *stubStreamer) {
				t.Helper()
				s.payload = breakSegment(decodeSegmentHex(t, fixtureSegmentHex))
				s.recordedChecksum = checksumOf(s.payload)
			},
			wantChecked: segments,
			wantOpened:  segments,
		},
		{
			// The record count of a segment is only known by parsing it.
			name: "record count not compared",
			giveStreamer: func(_ *testing.T, s *stubStreamer) {
				s.recordedChecksum = fixtureSegmentCRC32C
				s.recordedCount = 2
			},
			wantChecked: segments,
			wantOpened:  segments,
		},
		{
			name: "checksum mismatch",
			giveStreamer: func(_ *testing.T, s *stubStreamer) {
				s.recordedChecksum = fixtureSegmentCRC32
			},
			wantErr:     ErrChecksumMismatch,
			wantChecked: segments,
			wantOpened:  segments,
		},
		{
			name: "size mismatch",
			giveStreamer: func(_ *testing.T, s *stubStreamer) {
				s.recordedChecksum = fixtureSegmentCRC32C
				s.recordedSize = fixtureSegmentBytes + 1
			},
			wantErr:     ErrSizeMismatch,
			wantChecked: segments,
			wantOpened:  segments,
		},
		{
			name: "missing segments",
			giveStreamer: func(_ *testing.T, s *stubStreamer) {
				s.recordedChecksum = fixtureSegmentCRC32C
				s.missing = map[string]bool{}

				for i := range segments {
					s.missing[stubSegmentPath(i)] = true
				}
			},
			wantErr:     streamers.ErrSegmentMissing,
			wantChecked: segments,
			wantOpened:  segments,
		},
		{
			// A segment found by listing has nothing to be checked against.
			name: "listed segments are skipped",
			giveStreamer: func(_ *testing.T, s *stubStreamer) {
				s.fromManifest = false
			},
			wantSkipped: segments,
		},
		{
			name: "unrecorded segments are skipped",
			giveStreamer: func(_ *testing.T, s *stubStreamer) {
				s.fromManifest = false
				s.unrecorded = true
			},
			wantSkipped:    segments,
			wantUnrecorded: segments,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			streamer := newStubStreamer(decodeSegmentHex(t, fixtureSegmentHex), segments)
			streamer.fromManifest = true
			tt.giveStreamer(t, streamer)

			v := newTestSegValidator(t, streamer, WithParseSegments(false))

			report, err := v.Validate(t.Context(), CheckAll)
			require.NoError(t, err)

			assert.False(t, report.SegmentsParsed, msgSegmentsParsed)
			assert.Equal(t, tt.wantChecked, report.CheckedSegments, msgCheckedSegments)
			assert.Equal(t, tt.wantSkipped, report.SkippedSegments, msgSkippedSegments)
			assert.Equal(t, tt.wantUnrecorded, report.Manifests.Unrecorded, "unrecorded segments")
			assert.Equal(t, tt.wantOpened, streamer.opened.Load(), msgOpened)

			// Nothing is read out of a segment that is not parsed.
			assert.Zero(t, report.TotalRecords, msgRecordsRead)
			assert.Zero(t, report.TotalBytes, "bytes read")

			// A segment skipped is one the run is done with.
			progress := v.Progress()
			assert.Equal(t, tt.wantChecked, progress.CheckedSegments, msgCheckedSegments)
			assert.Equal(t, tt.wantSkipped, progress.SkippedSegments, msgSkippedSegments)
			assert.InDelta(t, maxPct, progress.CheckedPct, 0, "progress")

			issues := issuesOf(t, streamer)

			if tt.wantErr == nil {
				require.False(t, report.Failed(), msgValidateIssues, issues)
				assert.Empty(t, issues, "a run that found nothing wrong writes nothing")
				assert.Equal(t, tt.wantChecked, report.ValidSegments, "valid segments")

				return
			}

			assert.Equal(t, tt.wantChecked, report.InvalidSegments, "invalid segments")
			require.Len(t, issues, segments)
			assert.EqualValues(t, segments, report.Issues)

			for i := range issues {
				assert.Equal(t, models.IssueKindSegment, issues[i].Kind)
				assertIssueErr(t, &issues[i], tt.wantErr)
			}

			// Each mismatch is reported against the manifest that named it.
			assert.EqualValues(t, segments, report.Manifests.Problems, msgManifestIssues, issues)
		})
	}
}

// A segment too large for a restore is refused without being held, whether or
// not it is parsed.
func TestSegValidator_OversizedSegmentWithoutParsing(t *testing.T) {
	t.Parallel()

	streamer := newStubStreamer(nil, 1)
	streamer.fromManifest = true
	streamer.recordedSize = segmentSizeLimit + 1
	streamer.openFunc = func(string) (io.ReadCloser, error) {
		return io.NopCloser(io.LimitReader(zeroReader{}, segmentSizeLimit+1)), nil
	}

	report, err := newTestSegValidator(t, streamer, WithParseSegments(false)).Validate(t.Context(), CheckAll)
	require.NoError(t, err)

	issues := issuesOf(t, streamer)
	require.Len(t, issues, 1)
	assertIssueErr(t, &issues[0], ErrSegmentTooLarge)
	assert.EqualValues(t, 1, report.InvalidSegments)
}

func TestSegValidator_ManifestRecordsAreReported(t *testing.T) {
	t.Parallel()

	recorded := streamers.ManifestRecords{BaseRound: 10, IncrementalRound: 2, Unclassified: 3, ChangeStream: 5}

	tests := []struct {
		name        string
		giveParse   bool
		givePartial bool
	}{
		{name: "without parsing"},
		{name: "with parsing", giveParse: true},
		{name: "partial count", givePartial: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			streamer := newStubStreamer(decodeSegmentHex(t, fixtureSegmentHex), 1)
			streamer.fromManifest = true
			streamer.recordedChecksum = fixtureSegmentCRC32C
			streamer.stats.ManifestRecords = recorded
			streamer.stats.ManifestRecordsPartial = tt.givePartial

			report, err := newTestSegValidator(t, streamer, WithParseSegments(tt.giveParse)).
				Validate(t.Context(), CheckAll)
			require.NoError(t, err)

			assert.Equal(t, tt.giveParse, report.SegmentsParsed, msgSegmentsParsed)
			assert.Equal(t, models.ManifestRecordCounts{
				Total:            recorded.Total(),
				BaseRound:        recorded.BaseRound,
				IncrementalRound: recorded.IncrementalRound,
				Unclassified:     recorded.Unclassified,
				ChangeStream:     recorded.ChangeStream,
				Partial:          tt.givePartial,
			}, report.ManifestRecords)

			// The records read out of segments are counted only by parsing.
			wantRead := int64(0)
			if tt.giveParse {
				wantRead = 1
			}

			assert.Equal(t, wantRead, report.TotalRecords, msgRecordsRead)
		})
	}
}

// changeManifestSegments is the number of change stream segments of the one
// manifest the change stream tests run over, holding one record each.
const changeManifestSegments = 3

// newChangeManifestStreamer streams the segments of one change stream manifest
// recording recorded records, nil for none.
func newChangeManifestStreamer(t *testing.T, recorded *int64) *stubStreamer {
	t.Helper()

	payload := decodeSegmentHex(t, fixtureChangeSegmentHex)

	streamer := newStubStreamer(payload, changeManifestSegments)
	streamer.streamKind = streamers.ChangeStream
	streamer.fromManifest = true
	streamer.recordedChecksum = checksumOf(payload)
	streamer.changeManifestRecords = recorded
	streamer.manifestOf = func(int) string { return stubManifestPath(0) }

	return streamer
}

// countMismatches returns the manifest issues reporting a record count.
func countMismatches(issues []models.Issue) []models.Issue {
	var found []models.Issue

	for i := range issues {
		if issues[i].Kind == models.IssueKindManifest &&
			strings.Contains(issues[i].Error, ErrRecordCountMismatch.Error()) {
			found = append(found, issues[i])
		}
	}

	return found
}

func TestSegValidator_ChangeManifestRecordCountMismatch(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		giveRecorded int64
	}{
		{name: "more records recorded", giveRecorded: changeManifestSegments + 1},
		// A segment always holds a record, so a manifest recording none for
		// segments that hold some does not match them.
		{name: "no record recorded"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			streamer := newChangeManifestStreamer(t, &tt.giveRecorded)

			report, err := newTestSegValidator(t, streamer).Validate(t.Context(), CheckAll)
			require.NoError(t, err)

			issues := issuesOf(t, streamer)
			assert.EqualValues(t, 1, report.Manifests.Problems, msgManifestIssues, issues)

			mismatches := countMismatches(issues)
			require.Len(t, mismatches, 1, msgManifestIssues, issues)
			assert.Equal(t, stubManifestPath(0), mismatches[0].Manifest)
			assert.Equal(t, stubNS, mismatches[0].Namespace)
			assert.Equal(t, string(streamers.ChangeStream), mismatches[0].Stream)
			assert.Empty(t, mismatches[0].Segment, "a manifest count is not one of a segment")
			assert.True(t, report.Failed(), "a manifest its segments do not add up to fails the run")
		})
	}
}

// A change stream manifest that records records and names no segment does not
// hold what it records.
func TestCollector_ChangeManifestWithoutSegments(t *testing.T) {
	t.Parallel()

	var buf issueBuffer

	c := newCollector(newIssueWriter(&buf))
	c.changeManifests = make(map[string]*changeManifestCount)

	recorded := int64(changeManifestSegments)
	require.NoError(t, c.addChangeManifest(&streamers.ChangeManifest{
		Namespace: stubNS, Path: stubManifestPath(0), Records: &recorded,
	}))
	require.NoError(t, c.checkChangeManifests())

	assert.EqualValues(t, 1, c.manifestProblems.Load())
	assert.EqualValues(t, 1, c.issues.count())
	assert.Contains(t, buf.String(), ErrRecordCountMismatch.Error())
}

// The records of a change stream manifest are compared only when they are all
// parsed and the manifest records a count.
func TestSegValidator_ChangeManifestRecordCountNotCompared(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// giveRecorded is the num_records of the manifest, nil for none.
		giveRecorded *int64
		giveParse    bool
		giveSample   int
		// giveStreamer breaks the backup further.
		giveStreamer func(s *stubStreamer)
		// wantProblems is the number of manifest problems reported.
		wantProblems int64
	}{
		{
			name:         "segments add up to the manifest",
			giveRecorded: new(int64(changeManifestSegments)),
			giveParse:    true,
		},
		{
			name:      "manifest records no count",
			giveParse: true,
		},
		{
			// The segments of a sample are not all the segments of a manifest.
			name:         "sampled run",
			giveRecorded: new(int64(changeManifestSegments + 1)),
			giveParse:    true,
			giveSample:   changeManifestSegments,
		},
		{
			name:         "segments not parsed",
			giveRecorded: new(int64(changeManifestSegments + 1)),
		},
		{
			// The missing segment is the problem, reported once.
			name:         "segment of the manifest failed",
			giveRecorded: new(int64(changeManifestSegments)),
			giveParse:    true,
			giveStreamer: func(s *stubStreamer) {
				s.missing = map[string]bool{stubSegmentPath(1): true}
			},
			wantProblems: 1,
		},
		{
			// A manifest the streamer could not read whole did not name all
			// of its segments.
			name:         "manifest unreadable",
			giveRecorded: new(int64(changeManifestSegments + 1)),
			giveParse:    true,
			giveStreamer: func(s *stubStreamer) {
				s.manifestIssues = []streamers.ManifestIssue{{
					Err:       streamers.ErrManifestUnusable,
					Stream:    streamers.ChangeStream,
					Namespace: stubNS,
					Path:      stubManifestPath(0),
				}}
			},
			wantProblems: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			streamer := newChangeManifestStreamer(t, tt.giveRecorded)
			if tt.giveStreamer != nil {
				tt.giveStreamer(streamer)
			}

			report, err := newTestSegValidator(t, streamer, WithParseSegments(tt.giveParse)).
				Validate(t.Context(), tt.giveSample)
			require.NoError(t, err)

			issues := issuesOf(t, streamer)
			assert.Equal(t, tt.wantProblems, report.Manifests.Problems, msgManifestIssues, issues)
			assert.Empty(t, countMismatches(issues), msgManifestIssues, issues)
		})
	}
}

// A manifest records a CRC-32C as eight hexadecimal digits in either case;
// anything else matches no checksum.
func TestParseChecksum(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		give    string
		wantSum uint32
		wantOK  bool
	}{
		{name: "lower case", give: "33d1f0a2", wantSum: 0x33d1f0a2, wantOK: true},
		{name: "upper case", give: "33D1F0A2", wantSum: 0x33d1f0a2, wantOK: true},
		{name: "leading zeros", give: "00001234", wantSum: 0x1234, wantOK: true},
		{name: "too few digits", give: "1234"},
		{name: "seven digits", give: "3d1f0a2"},
		{name: "nine digits", give: "033d1f0a2"},
		{name: "prefixed", give: "0x1234ab"},
		{name: "not hexadecimal", give: "33d1f0ag"},
		{name: "empty"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			sum, ok := parseChecksum(tt.give)
			assert.Equal(t, tt.wantOK, ok)
			assert.Equal(t, tt.wantSum, sum)
		})
	}
}

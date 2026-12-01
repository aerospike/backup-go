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
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/aerospike/backup-go/pkg/server/segvalidator/models"
	"github.com/aerospike/backup-go/pkg/server/segvalidator/streamers"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	// msgIssues is the failure of a run that wrote the wrong issues.
	msgIssues = "issues: %+v"
	// diskBackupID is the backup the on-disk tests write.
	diskBackupID = "527139338"
	// diskManifestDir and diskDataDir are the directories of the query stream
	// of a backup on disk.
	diskManifestDir = "manifest"
	diskDataDir     = "data"
	// diskPartitionDir formats the directory of a partition.
	diskPartitionDir = "p%d"
)

// A writer gets one JSON object per line, each ended by a newline, written as
// it is, and the first write that fails fails every write after it.
func TestIssueWriter(t *testing.T) {
	t.Parallel()

	const manifestPath = "bk/ns/a&b<c>/query-stream/manifest/0-7-0000181197010-0.json"

	t.Run("lines", func(t *testing.T) {
		t.Parallel()

		var buf bytes.Buffer

		w := newIssueWriter(&buf)
		require.NoError(t, w.write(&models.Issue{Kind: models.IssueKindManifest, Manifest: manifestPath, Error: "x"}))
		require.NoError(t, w.write(&models.Issue{Kind: models.IssueKindCommit, Error: "y"}))

		lines := bytes.SplitAfter(buf.Bytes(), []byte("\n"))
		require.Len(t, lines, 3, "two lines and nothing after the last newline")
		assert.Empty(t, lines[2])
		assert.Contains(t, string(lines[0]), manifestPath, "paths written as they are")
		assert.EqualValues(t, 2, w.count())
	})

	t.Run("failing writer", func(t *testing.T) {
		t.Parallel()

		w := newIssueWriter(errWriter{err: errWrite})

		require.ErrorIs(t, w.write(&models.Issue{Kind: models.IssueKindCommit}), errWrite)
		require.ErrorIs(t, w.write(&models.Issue{Kind: models.IssueKindCommit}), errWrite,
			"a write after a failed one fails too")
		assert.Zero(t, w.count())
	})
}

// signalingWriter closes written once the first issue is written.
type signalingWriter struct {
	bytes.Buffer

	written chan struct{}
	once    sync.Once
}

func (w *signalingWriter) Write(p []byte) (int, error) {
	n, err := w.Buffer.Write(p)
	w.once.Do(func() { close(w.written) })

	return n, err
}

// An issue is written as it is found, not once the run is over: the second
// segment is served only once the issue of the first one is written.
func TestSegValidator_IssuesAreWrittenAsFound(t *testing.T) {
	t.Parallel()

	payload := decodeSegmentHex(t, fixtureSegmentHex)
	w := &signalingWriter{written: make(chan struct{})}

	streamer := newStubStreamer(payload, 2)
	streamer.openFunc = func(segmentPath string) (io.ReadCloser, error) {
		if segmentPath == stubSegmentPath(0) {
			return io.NopCloser(bytes.NewReader(breakSegment(payload))), nil
		}

		select {
		case <-w.written:
			return io.NopCloser(bytes.NewReader(payload)), nil
		case <-time.After(10 * time.Second):
			return nil, errors.New("the issue of the first segment was not written yet")
		}
	}

	v, err := NewSegValidator(streamer, w, WithParseSegments(true), WithParallel(1))
	require.NoError(t, err)

	report, err := v.Validate(t.Context(), CheckAll)
	require.NoError(t, err)

	issues := readIssues(t, w.Bytes())
	require.Len(t, issues, 1, msgIssues, issues)
	assert.Equal(t, stubSegmentPath(0), issues[0].Segment)
	assert.EqualValues(t, 1, report.InvalidSegments)
}

// A segment whose read the run stopped is no issue of the segment.
func TestSegValidator_StoppedRunWritesNoFalseIssues(t *testing.T) {
	t.Parallel()

	for _, parse := range []bool{false, true} {
		t.Run(fmt.Sprintf("parse %v", parse), func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			streamer := newStubStreamer(decodeSegmentHex(t, fixtureSegmentHex), 100)
			streamer.fromManifest = true
			streamer.recordedChecksum = fixtureSegmentCRC32C
			streamer.openFunc = func(string) (io.ReadCloser, error) {
				// The run stops while the segment is downloaded.
				cancel()

				return nil, fmt.Errorf("failed to download: %w", context.Canceled)
			}

			_, err := newTestSegValidator(t, streamer, WithParseSegments(parse)).Validate(ctx, CheckAll)
			require.ErrorIs(t, err, context.Canceled)
			assert.Empty(t, issuesOf(t, streamer), "issues written by a stopped run")
		})
	}
}

// A writer that fails stops the run: it checks no more segments, whether the
// segments are parsed or only compared with what their manifest records.
func TestSegValidator_IssuesWriterFailureStopsTheRun(t *testing.T) {
	t.Parallel()

	const segments = 10_000

	payload := decodeSegmentHex(t, fixtureSegmentHex)

	for _, parse := range []bool{false, true} {
		t.Run(fmt.Sprintf("parse=%t", parse), func(t *testing.T) {
			t.Parallel()

			// A broken segment fails the checksum its manifest records as
			// much as its parse.
			streamer := newStubStreamer(payload, segments)
			streamer.fromManifest = true
			streamer.recordedChecksum = fixtureSegmentCRC32C
			streamer.openFunc = func(string) (io.ReadCloser, error) {
				return io.NopCloser(bytes.NewReader(breakSegment(payload))), nil
			}

			v, err := NewSegValidator(streamer, errWriter{err: errWrite}, WithParseSegments(parse), WithParallel(1))
			require.NoError(t, err)

			_, err = v.Validate(t.Context(), CheckAll)
			require.ErrorIs(t, err, errWrite)
			assert.Less(t, streamer.opened.Load(), int64(segments/2), "segments checked after the writer failed")
		})
	}
}

// diskBackup is a backup of the query stream written on disk the way the server
// writes one.
type diskBackup struct {
	root string
	// segments are the segments of every partition, in order.
	segments [][]string
}

// manifest locates the manifest of a partition.
func (b *diskBackup) manifest(partition int) string {
	return filepath.Join(diskStreamDir(b.root, diskBackupID, diskManifestDir),
		fmt.Sprintf("%d-7-0000181197010-%06x.json", partition, partition))
}

// writeDiskBackup writes partitions partitions of perPart copies of the segment
// fixture each, and a manifest per partition recording them as the server does.
func writeDiskBackup(t *testing.T, partitions, perPart int) *diskBackup {
	t.Helper()

	b := &diskBackup{root: t.TempDir()}
	payload := decodeSegmentHex(t, fixtureSegmentHex)

	require.NoError(t, os.MkdirAll(diskStreamDir(b.root, diskBackupID, diskManifestDir), 0o750))

	for p := range partitions {
		dir := filepath.Join(diskStreamDir(b.root, diskBackupID, diskDataDir), fmt.Sprintf(diskPartitionDir, p))
		require.NoError(t, os.MkdirAll(dir, 0o750))

		var entries []string

		segments := make([]string, 0, perPart)

		for i := range perPart {
			name := fmt.Sprintf("7-%010d-%06x.seg", p*100+i, p)
			require.NoError(t, os.WriteFile(filepath.Join(dir, name), payload, 0o600))

			segments = append(segments, filepath.Join(dir, name))
			entries = append(entries, fmt.Sprintf(`{"segment_name":%q,"size":%d,"checksum":%q,"record_count":1}`,
				path.Join(diskBackupID, "ns", diskNamespace, "query-stream", diskDataDir, fmt.Sprintf(diskPartitionDir, p), name),
				len(payload), fixtureSegmentCRC32C))
		}

		body := fmt.Sprintf(`{"backup_id":%q,"namespace":%q,"partition_id":%d,"num_incr_records":0,"segments":[%s]}`,
			diskBackupID, diskNamespace, p, joinEntries(entries))
		require.NoError(t, os.WriteFile(b.manifest(p), []byte(body), 0o600))

		b.segments = append(b.segments, segments)
	}

	writeCommitRecord(t, b.root, diskBackupID, diskNamespace)

	return b
}

// joinEntries joins the segment entries of a manifest.
func joinEntries(entries []string) string {
	var buf bytes.Buffer

	for i, entry := range entries {
		if i > 0 {
			buf.WriteByte(',')
		}

		buf.WriteString(entry)
	}

	return buf.String()
}

// The default run, which checks the segments against their manifests without
// parsing them, over a backup on disk read by a real streamer.
func TestSegValidator_DefaultRunOnDisk(t *testing.T) {
	t.Parallel()

	const (
		partitions = 3
		perPart    = 2
		segments   = partitions * perPart
	)

	tests := []struct {
		name string
		// giveBreak breaks the backup.
		giveBreak func(t *testing.T, b *diskBackup)
		// wantKind and wantErr describe the one issue written, none when
		// wantKind is empty.
		wantKind    models.IssueKind
		wantErr     error
		wantChecked int64
		wantSkipped int64
	}{
		{
			name:        "sound backup",
			wantChecked: segments,
		},
		{
			name: "segment whose bytes rotted",
			giveBreak: func(t *testing.T, b *diskBackup) {
				t.Helper()
				require.NoError(t, os.WriteFile(b.segments[1][0],
					breakSegment(decodeSegmentHex(t, fixtureSegmentHex)), 0o600))
			},
			wantKind:    models.IssueKindSegment,
			wantErr:     ErrChecksumMismatch,
			wantChecked: segments,
		},
		{
			name: "segment gone",
			giveBreak: func(t *testing.T, b *diskBackup) {
				t.Helper()
				require.NoError(t, os.Remove(b.segments[1][0]))
			},
			wantKind:    models.IssueKindSegment,
			wantErr:     streamers.ErrSegmentMissing,
			wantChecked: segments,
		},
		{
			// A restore does not read a segment no manifest names.
			name: "segment no manifest names",
			giveBreak: func(t *testing.T, b *diskBackup) {
				t.Helper()
				require.NoError(t, os.WriteFile(filepath.Join(filepath.Dir(b.segments[0][0]), "7-9999999999-000000.seg"),
					decodeSegmentHex(t, fixtureSegmentHex), 0o600))
			},
			wantChecked: segments,
			wantSkipped: 1,
		},
		{
			// The segments of the broken manifest are left unnamed by it.
			name: "manifest broken",
			giveBreak: func(t *testing.T, b *diskBackup) {
				t.Helper()
				require.NoError(t, os.WriteFile(b.manifest(2), []byte(`{"segments":[`), 0o600))
			},
			wantKind:    models.IssueKindManifest,
			wantErr:     streamers.ErrManifestUnusable,
			wantChecked: segments - perPart,
			wantSkipped: perPart,
		},
		{
			// A restore of the partition would load the records of another
			// one, so the manifest is refused and its own segments are left
			// unnamed.
			name: "manifest naming a segment of another partition",
			giveBreak: func(t *testing.T, b *diskBackup) {
				t.Helper()

				payload := decodeSegmentHex(t, fixtureSegmentHex)
				other := path.Join(diskBackupID, "ns", diskNamespace, "query-stream", diskDataDir,
					fmt.Sprintf(diskPartitionDir, 1), filepath.Base(b.segments[1][0]))
				body := fmt.Sprintf(`{"backup_id":%q,"namespace":%q,"partition_id":0,"num_incr_records":0,`+
					`"segments":[{"segment_name":%q,"size":%d,"checksum":%q,"record_count":1}]}`,
					diskBackupID, diskNamespace, other, len(payload), fixtureSegmentCRC32C)
				require.NoError(t, os.WriteFile(b.manifest(0), []byte(body), 0o600))
			},
			wantKind:    models.IssueKindManifest,
			wantErr:     streamers.ErrManifestUnusable,
			wantChecked: segments - perPart,
			wantSkipped: perPart,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := writeDiskBackup(t, partitions, perPart)
			if tt.giveBreak != nil {
				tt.giveBreak(t, b)
			}

			streamer, err := streamers.NewLocal(b.root, diskBackupID)
			require.NoError(t, err)

			var buf bytes.Buffer

			v, err := NewSegValidator(streamer, &buf)
			require.NoError(t, err)

			report, err := v.Validate(t.Context(), CheckAll)
			require.NoError(t, err)

			issues := readIssues(t, buf.Bytes())

			assert.False(t, report.SegmentsParsed, msgSegmentsParsed)
			assert.Equal(t, tt.wantChecked, report.CheckedSegments, msgCheckedSegments)
			assert.Equal(t, tt.wantSkipped, report.SkippedSegments, msgSkippedSegments)
			assert.EqualValues(t, len(issues), report.Issues, msgIssues, issues)

			if tt.wantKind == "" {
				assert.Empty(t, issues, "a sound backup writes nothing")
				assert.False(t, report.Failed(), msgIssues, issues)

				return
			}

			require.Len(t, issues, 1, msgIssues, issues)
			assert.Equal(t, tt.wantKind, issues[0].Kind)
			assert.Equal(t, string(streamers.QueryStream), issues[0].Stream)
			assertIssueErr(t, &issues[0], tt.wantErr)
			assert.True(t, report.Failed())
		})
	}
}

// A run whose streamer refuses to start it, as one serving another run does,
// reports no progress of that other run.
func TestSegValidator_ProgressOfARunThatDidNotStart(t *testing.T) {
	t.Parallel()

	// What the streamer reports is what another run, over a backup holding
	// nothing, left: every segment named and counted.
	streamer := newStubStreamer(decodeSegmentHex(t, fixtureSegmentHex), 0)
	streamer.named.Store(true)
	streamer.countDone.Store(true)
	streamer.startErr = streamers.ErrRunning

	v := newTestSegValidator(t, streamer)

	_, err := v.Validate(t.Context(), CheckAll)
	require.ErrorIs(t, err, streamers.ErrRunning)

	p := v.Progress()
	assert.Zero(t, p.Pct, "progress of another run")
	assert.False(t, p.CountDone, "count of another run")
}

// A Validate called while another goes on is refused, and leaves the progress
// of the one going on alone.
func TestSegValidator_OneValidateAtATime(t *testing.T) {
	t.Parallel()

	const segments = 3

	streamer := newStubStreamer(decodeSegmentHex(t, fixtureSegmentHex), segments)

	// The first run checks its segments, then waits on the count of the
	// backup until the gate opens.
	gate := make(chan struct{})
	streamer.countGate = gate

	v := newTestSegValidator(t, streamer)

	done := make(chan error, 1)

	go func() {
		_, err := v.Validate(t.Context(), CheckAll)
		done <- err
	}()

	require.Eventually(t, func() bool { return v.Progress().CheckedSegments == segments },
		10*time.Second, time.Millisecond, "first run checked its segments")

	// The second call returns at once; one let through would wait on the gate
	// with the first, which the deadline turns into a failure.
	second := make(chan error, 1)

	go func() {
		_, err := v.Validate(t.Context(), CheckAll)
		second <- err
	}()

	select {
	case err := <-second:
		require.ErrorIs(t, err, streamers.ErrRunning)
	case <-time.After(10 * time.Second):
		require.FailNow(t, "a Validate called while another goes on was not refused")
	}

	assert.EqualValues(t, segments, v.Progress().CheckedSegments, "progress of the run going on")

	close(gate)
	require.NoError(t, <-done)
}

// A sampled run that does not parse its segments, which skips a segment no
// manifest records, draws its sample from the segments the manifests record
// alone, so it checks as many segments as asked even when a stream holds
// segments no manifest records. One that parses checks those segments too.
func TestSegValidator_SampleWithoutParsingChecksRecordedSegments(t *testing.T) {
	t.Parallel()

	const (
		sampleSize = 10
		node       = "BB951D8A16DC700"
		unrecorded = 30
	)

	tests := []struct {
		name  string
		parse bool
	}{
		{name: "without parsing"},
		{name: "with parsing", parse: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := writeDiskBackup(t, 3, 10)

			// A change stream node whose data no manifest records.
			data := filepath.Join(b.root, diskBackupID, "ns", diskNamespace, "change-stream", node, diskDataDir)
			require.NoError(t, os.MkdirAll(data, 0o750))

			payload := decodeSegmentHex(t, fixtureSegmentHex)
			for i := range unrecorded {
				name := fmt.Sprintf("0-%010d-%s.seg", i, node[:6])
				require.NoError(t, os.WriteFile(filepath.Join(data, name), payload, 0o600))
			}

			streamer, err := streamers.NewLocal(b.root, diskBackupID, streamers.WithSeed(1))
			require.NoError(t, err)

			var buf bytes.Buffer

			v, err := NewSegValidator(streamer, &buf, WithParseSegments(tt.parse))
			require.NoError(t, err)

			report, err := v.Validate(t.Context(), sampleSize)
			require.NoError(t, err)

			assert.Equal(t, int64(sampleSize), report.CheckedSegments, msgCheckedSegments)
			assert.Zero(t, report.SkippedSegments, msgSkippedSegments)
		})
	}
}

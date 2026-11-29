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
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aerospike/backup-go/pkg/server/segvalidator/models"
	"github.com/aerospike/backup-go/pkg/server/segvalidator/segment"
	"github.com/aerospike/backup-go/pkg/server/segvalidator/streamers"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The ASBK v1 frame around a 64 byte body holding one record. The headers of
// the two streams differ in the block type only.
const (
	fixtureFrameHeaderHex       = "4153424b01000000010000002000000040000000000000001000000000000000"
	fixtureChangeFrameHeaderHex = "4153424b01000000020000002000000040000000000000001000000000000000"
	fixtureFrameFooterHex       = "01000000000000000000000000000000"
)

// The 64 byte flat record of the segment fixtures, holding set "demo" and a
// single string bin. Its digest starts 01 02 03 04, which places it in
// partition fixturePartition. The two variants differ in the flags word only.
const (
	fixtureRecordMagicHex      = "01f27a03"
	fixtureRecordFlagsHex      = "03005000"
	fixtureCompressedFlagsHex  = "0300d000"
	fixtureRecordDigestTailHex = "0102030405060708090a0b0c0d0e0f10111213140000" +
		"00000001000464656d6f010161030500000068656c6c6fe127ea0700000000000000"
)

// fixtureSegmentHex is a one record segment.
const fixtureSegmentHex = fixtureFrameHeaderHex +
	fixtureRecordMagicHex + fixtureRecordFlagsHex + fixtureRecordDigestTailHex +
	fixtureFrameFooterHex

// fixtureChangeSegmentHex is the same segment as the change stream writes it.
const fixtureChangeSegmentHex = fixtureChangeFrameHeaderHex +
	fixtureRecordMagicHex + fixtureRecordFlagsHex + fixtureRecordDigestTailHex +
	fixtureFrameFooterHex

// fixtureCompressedHex is the same segment with the is_compressed flag set.
const fixtureCompressedHex = fixtureFrameHeaderHex +
	fixtureRecordMagicHex + fixtureCompressedFlagsHex + fixtureRecordDigestTailHex +
	fixtureFrameFooterHex

const (
	stubBackupID = "519118324"
	stubNS       = "source-ns1"

	// fixtureSegmentBytes is the size of the segment fixtures, frame included.
	fixtureSegmentBytes = 112
	// fixtureRecordBytes is the size of the record a segment fixture holds.
	fixtureRecordBytes = 64
	// fixtureFrameHeaderBytes is where the record of a segment fixture starts.
	fixtureFrameHeaderBytes = 32
	// fixturePartition is the partition the record of the fixtures belongs to.
	fixturePartition = 0x201
	// fixtureSegmentCRC32C is the CRC-32C of fixtureSegmentHex, the checksum
	// the server records for it.
	fixtureSegmentCRC32C = "33d1f0a2"
	// fixtureSegmentCRC32 is the IEEE CRC-32 of fixtureSegmentHex.
	fixtureSegmentCRC32 = "68139db6"
)

// Messages repeated across the tests.
const (
	msgValidateIssues   = "Validate() reported issues: %+v"
	msgReport           = "report = %+v"
	msgTotalSegments    = "total segments"
	msgCheckedSegments  = "checked segments"
	msgWaitingForCount  = "segments are checked, waiting for the total segment count"
	runFull             = "full run"
	runSampled          = "sampled run"
	countFailureMessage = "listing failed"
)

// testTimeout bounds how long a test waits for something that, when the code
// is right, happens at once.
const testTimeout = 10 * time.Second

const (
	msgRunOver       = "progress of a run that is over"
	msgCountDone     = "count done"
	msgCountFailed   = "failed to count the segments of the backup, the total is unknown"
	msgWaitNotLogged = "the wait for the segment count was not logged"
	// diskNamespace is the namespace of the backups the tests write on disk.
	diskNamespace = "test"
)

// diskStreamDir locates a directory of the query stream of a backup written on
// disk.
func diskStreamDir(root, backupID, dir string) string {
	return filepath.Join(root, backupID, "ns", diskNamespace, "query-stream", dir)
}

// writeCommitRecord writes the commit record of a complete strict backup.
func writeCommitRecord(t *testing.T, root, backupID, namespace string) {
	t.Helper()

	metadata := `{"backup_id":"` + backupID + `","namespace":"` + namespace +
		`","status":"complete","achieved_consistency":"strict"}`
	require.NoError(t, os.WriteFile(filepath.Join(root, backupID, "metadata.json"), []byte(metadata), 0o600),
		"write commit record")
}

var errOpenSegment = errors.New("open failed")

// stubSegmentPath names the nth segment a stubStreamer streams. Every one of
// them sits in the partition the fixture record belongs to.
func stubSegmentPath(n int) string {
	return stubQuerySegmentPath(fixturePartition, n)
}

// stubQuerySegmentPath names the nth query stream segment of a partition.
func stubQuerySegmentPath(partition, n int) string {
	return fmt.Sprintf("%s/ns/%s/query-stream/data/p%d/s%d.seg", stubBackupID, stubNS, partition, n)
}

// stubManifestPath names the manifest a stubStreamer says segment n came from.
func stubManifestPath(n int) string {
	return stubQueryManifestPath(fixturePartition, n)
}

// stubQueryManifestPath names manifest n of a partition, n standing in for the
// regime to keep the names apart.
func stubQueryManifestPath(partition, n int) string {
	return fmt.Sprintf("%s/ns/%s/query-stream/manifest/%d-%d-0000000000000-0.json",
		stubBackupID, stubNS, partition, n)
}

// stubStreamer streams segments without holding them: they are generated as
// they are sent, so a test can ask for more of them than would fit in memory.
// Every download it serves is counted, which is how a test proves that a
// sampled run downloads the sample and nothing else.
type stubStreamer struct {
	payload   []byte
	streamErr error
	openFunc  func(path string) (io.ReadCloser, error)
	// missing are the paths the storage does not hold.
	missing map[string]bool
	// recordedSize is the size the manifests claim, when it differs from the
	// size of the payload.
	recordedSize int64
	// recordedChecksum is the CRC-32C the manifests claim.
	recordedChecksum string
	// recordedCount is the number of records the manifests claim.
	recordedCount int64
	// stats is what the streamer reports having seen.
	stats streamers.Stats
	// segments is the number of segments the backup holds.
	segments int
	// fromManifest makes every segment one a manifest named.
	fromManifest bool
	// unrecorded makes every segment one no manifest names.
	unrecorded bool
	// streamKind is the stream every segment belongs to, but the last
	// changeSegments of them.
	streamKind streamers.Stream
	// changeSegments is the number of segments, taken from the end, that
	// belong to the change stream and are served changePayload.
	changeSegments int
	// changePayload is what a change stream segment holds when
	// changeSegments is set.
	changePayload []byte
	// round is the round every query stream segment belongs to.
	round streamers.Round
	// pathOf names the nth segment.
	pathOf func(n int) string
	// manifestOf names the manifest the nth segment came from, when
	// fromManifest is set.
	manifestOf func(n int) string

	// countGate, when set, keeps a run counting the segments of the backup
	// after its segments are sent, until it is closed. Without it the count
	// is over before the run starts naming.
	countGate <-chan struct{}
	// countErr is why the count of the segments of the backup failed.
	countErr error
	// noCount makes the streamer one that does not count at all.
	noCount bool
	// named, namedCount and countDone are how far the last run went.
	named      atomic.Bool
	namedCount atomic.Int64
	countDone  atomic.Bool

	opened atomic.Int64
}

func newStubStreamer(payload []byte, segments int) *stubStreamer {
	return &stubStreamer{
		payload:    payload,
		segments:   segments,
		streamKind: streamers.QueryStream,
		pathOf:     stubSegmentPath,
		manifestOf: stubManifestPath,
	}
}

func (s *stubStreamer) BackupID() string {
	return stubBackupID
}

func (s *stubStreamer) StreamAll(ctx context.Context, out chan<- streamers.Segment) error {
	return s.run(ctx, s.segments, out)
}

func (s *stubStreamer) StreamSample(
	ctx context.Context, n int, out chan<- streamers.Segment,
) error {
	return s.run(ctx, min(n, s.segments), out)
}

// run names count segments and, while countGate holds, keeps counting the
// backup after out is closed, as the streamers of this module do.
func (s *stubStreamer) run(ctx context.Context, count int, out chan<- streamers.Segment) error {
	s.named.Store(false)
	s.countDone.Store(s.countGate == nil && !s.noCount)

	defer func() { s.countDone.Store(!s.noCount) }()

	if err := s.stream(ctx, count, out); err != nil {
		return err
	}

	if s.countGate == nil {
		return nil
	}

	select {
	case <-s.countGate:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *stubStreamer) stream(ctx context.Context, count int, out chan<- streamers.Segment) error {
	defer close(out)

	if s.streamErr != nil {
		return s.streamErr
	}

	for i := range count {
		seg := streamers.Segment{
			Namespace: stubNS,
			Stream:    s.streamKind,
			Path:      s.pathOf(i),
			Size:      int64(len(s.payload)),
		}

		if seg.Stream == streamers.QueryStream {
			seg.Round = s.round
		}

		if i >= count-s.changeSegments {
			seg.Stream = streamers.ChangeStream
			seg.Round = streamers.RoundUnknown
			seg.Size = int64(len(s.changePayload))
		}

		seg.Unrecorded = s.unrecorded

		if s.fromManifest {
			seg.Manifest = s.manifestOf(i)
			seg.Checksum = s.recordedChecksum
			seg.RecordCount = s.recordedCount

			if s.recordedSize != 0 {
				seg.Size = s.recordedSize
			}
		}

		select {
		case out <- seg:
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	s.namedCount.Store(int64(count))
	s.named.Store(true)

	return nil
}

func (s *stubStreamer) OpenSegment(
	_ context.Context, seg *streamers.Segment,
) (io.ReadCloser, error) {
	s.opened.Add(1)

	if s.missing[seg.Path] {
		return nil, fmt.Errorf("%w: %s", streamers.ErrSegmentMissing, seg.Path)
	}

	if s.openFunc != nil {
		return s.openFunc(seg.Path)
	}

	if s.changeSegments > 0 && seg.Stream == streamers.ChangeStream {
		return io.NopCloser(bytes.NewReader(s.changePayload)), nil
	}

	return io.NopCloser(bytes.NewReader(s.payload)), nil
}

func (s *stubStreamer) Stats() streamers.Stats {
	stats := s.stats
	stats.Segments = s.namedCount.Load()
	stats.Named = s.named.Load()
	stats.SegmentsCounted = int64(s.segments)
	stats.SegmentsEstimate = int64(s.segments)
	stats.CountDone = s.countDone.Load()
	stats.CountErr = s.countErr

	return stats
}

// signalHandler is a log handler closing logged once a record with message is
// logged at level, and counting the records with it.
type signalHandler struct {
	level   slog.Level
	message string
	once    sync.Once
	logged  chan struct{}
	times   atomic.Int64
}

func newSignalHandler(level slog.Level, message string) *signalHandler {
	return &signalHandler{level: level, message: message, logged: make(chan struct{})}
}

func (h *signalHandler) Enabled(context.Context, slog.Level) bool { return true }

//nolint:gocritic // the signature is fixed by slog.Handler.
func (h *signalHandler) Handle(_ context.Context, r slog.Record) error {
	if r.Level == h.level && r.Message == h.message {
		h.times.Add(1)
		h.once.Do(func() { close(h.logged) })
	}

	return nil
}

func (h *signalHandler) WithAttrs([]slog.Attr) slog.Handler { return h }

func (h *signalHandler) WithGroup(string) slog.Handler { return h }

// zeroReader is an endless source of zero bytes.
type zeroReader struct{}

func (zeroReader) Read(p []byte) (int, error) {
	clear(p)

	return len(p), nil
}

// decodeSegmentHex turns a fixture into bytes.
func decodeSegmentHex(t *testing.T, s string) []byte {
	t.Helper()

	b, err := hex.DecodeString(s)
	require.NoError(t, err, "decode fixture")

	return b
}

// breakSegment returns a copy of the segment with a digest byte flipped, which
// breaks the end marker of its first record.
func breakSegment(payload []byte) []byte {
	broken := bytes.Clone(payload)
	broken[fixtureFrameHeaderBytes+8] ^= 0xff

	return broken
}

func newTestSegValidator(t *testing.T, streamer Streamer, opts ...Option) *SegValidator {
	t.Helper()

	v, err := NewSegValidator(streamer, opts...)
	require.NoError(t, err)

	return v
}

func TestSegValidator_ValidateReadableBackup(t *testing.T) {
	t.Parallel()

	const segments = 3

	streamer := newStubStreamer(decodeSegmentHex(t, fixtureSegmentHex), segments)

	report, err := newTestSegValidator(t, streamer).Validate(t.Context(), CheckAll)
	require.NoError(t, err)
	require.False(t, report.Failed(), msgValidateIssues, report.Issues)

	assert.Equal(t, stubBackupID, report.BackupID)

	require.EqualValues(t, segments, report.TotalSegments)
	require.EqualValues(t, segments, report.CheckedSegments)
	require.EqualValues(t, segments, report.ValidSegments)

	assert.EqualValues(t, segments, report.TotalRecords)
	assert.EqualValues(t, segments*fixtureRecordBytes, report.TotalBytes)
}

func TestSegValidator_RecordsPerStreamAndRound(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		streamKind     streamers.Stream
		round          streamers.Round
		segments       int
		changeSegments int
		// changeSkipped makes the streamer skip the change stream, as it does
		// for a fuzzy backup.
		changeSkipped    bool
		unrecorded       bool
		wantBase         int64
		wantIncremental  int64
		wantUnclassified int64
		wantChange       int64
		wantUnrecorded   int64
	}{
		{
			name:       "base round",
			streamKind: streamers.QueryStream,
			round:      streamers.RoundBase,
			segments:   3,
			wantBase:   3,
		},
		{
			name:            "incremental round",
			streamKind:      streamers.QueryStream,
			round:           streamers.RoundIncremental,
			segments:        2,
			wantIncremental: 2,
		},
		{
			name:             "round unknown",
			streamKind:       streamers.QueryStream,
			segments:         2,
			wantUnclassified: 2,
		},
		{
			name:       "change stream only",
			streamKind: streamers.ChangeStream,
			segments:   2,
			wantChange: 2,
		},
		{
			name:           "both streams",
			streamKind:     streamers.QueryStream,
			round:          streamers.RoundBase,
			segments:       5,
			changeSegments: 2,
			wantBase:       3,
			wantChange:     2,
		},
		{
			name:          "fuzzy backup skips change stream",
			streamKind:    streamers.QueryStream,
			round:         streamers.RoundBase,
			segments:      3,
			changeSkipped: true,
			wantBase:      3,
		},
		{
			name:             "unrecorded segments",
			streamKind:       streamers.QueryStream,
			segments:         4,
			changeSegments:   1,
			unrecorded:       true,
			wantUnclassified: 3,
			wantChange:       1,
			wantUnrecorded:   4,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			payload := decodeSegmentHex(t, fixtureSegmentHex)
			if tt.streamKind == streamers.ChangeStream {
				payload = decodeSegmentHex(t, fixtureChangeSegmentHex)
			}

			streamer := newStubStreamer(payload, tt.segments)
			streamer.streamKind = tt.streamKind
			streamer.round = tt.round
			streamer.changeSegments = tt.changeSegments
			streamer.changePayload = decodeSegmentHex(t, fixtureChangeSegmentHex)
			streamer.stats.ChangeStreamSkipped = tt.changeSkipped
			streamer.unrecorded = tt.unrecorded

			report, err := newTestSegValidator(t, streamer).Validate(t.Context(), CheckAll)
			require.NoError(t, err)
			require.False(t, report.Failed(), msgValidateIssues, report.Issues)

			assert.Equal(t, tt.wantBase, report.BaseRoundRecords)
			assert.Equal(t, tt.wantIncremental, report.IncrementalRoundRecords)
			assert.Equal(t, tt.wantUnclassified, report.UnclassifiedRecords)
			assert.Equal(t, tt.wantChange, report.ChangeStreamRecords)
			assert.Equal(t,
				tt.wantBase+tt.wantIncremental+tt.wantUnclassified+tt.wantChange,
				report.TotalRecords)
			assert.Equal(t, tt.wantUnrecorded, report.Manifests.UnrecordedRecords)
			assert.Equal(t, tt.changeSkipped, report.Commit.ChangeStreamSkipped)
		})
	}
}

func TestSegValidator_UnrestorableSegmentIsRefused(t *testing.T) {
	t.Parallel()

	otherPartitionSegment := func(n int) string {
		return stubQuerySegmentPath(fixturePartition+1, n)
	}

	tests := []struct {
		wantErr      error
		pathOf       func(n int) string
		manifestOf   func(n int) string
		name         string
		give         string
		fromManifest bool
	}{
		{
			name:       "compressed record",
			give:       fixtureCompressedHex,
			pathOf:     stubSegmentPath,
			manifestOf: stubManifestPath,
			wantErr:    segment.ErrCompressedRecord,
		},
		{
			name:       "listed record outside the partition of its directory",
			give:       fixtureSegmentHex,
			pathOf:     otherPartitionSegment,
			manifestOf: stubManifestPath,
			wantErr:    segment.ErrWrongPartition,
		},
		{
			name:         "record outside the partition of its manifest",
			give:         fixtureSegmentHex,
			fromManifest: true,
			pathOf:       stubSegmentPath,
			manifestOf: func(n int) string {
				return stubQueryManifestPath(fixturePartition+1, n)
			},
			wantErr: segment.ErrWrongPartition,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			streamer := newStubStreamer(decodeSegmentHex(t, tt.give), 1)
			streamer.fromManifest = tt.fromManifest
			// Only fixtureSegmentHex is streamed from a manifest.
			streamer.recordedChecksum = fixtureSegmentCRC32C
			streamer.pathOf = tt.pathOf
			streamer.manifestOf = tt.manifestOf

			report, err := newTestSegValidator(t, streamer).Validate(t.Context(), CheckAll)
			require.NoError(t, err)

			require.Len(t, report.Issues, 1)
			require.ErrorIs(t, report.Issues[0].Err, tt.wantErr)

			assert.Zero(t, report.ValidSegments)
			assert.EqualValues(t, 1, report.InvalidSegments)
		})
	}
}

func TestSegValidator_ChangeStreamIsNotPartitionChecked(t *testing.T) {
	t.Parallel()

	// A change stream segment mixes partitions, so the directory it sits in
	// says nothing about its records.
	streamer := newStubStreamer(decodeSegmentHex(t, fixtureChangeSegmentHex), 1)
	streamer.streamKind = streamers.ChangeStream
	streamer.pathOf = func(n int) string {
		return fmt.Sprintf("%s/ns/%s/change-stream/BB951D8A16DC7A2/data/p0/s%d.seg",
			stubBackupID, stubNS, n)
	}

	report, err := newTestSegValidator(t, streamer).Validate(t.Context(), CheckAll)
	require.NoError(t, err)
	require.False(t, report.Failed(), msgValidateIssues, report.Issues)
}

func TestSegValidator_ManifestPartitionOutranksDirectory(t *testing.T) {
	t.Parallel()

	// The server restores a segment into the partition of the manifest naming
	// it, wherever the segment sits.
	streamer := newStubStreamer(decodeSegmentHex(t, fixtureSegmentHex), 1)
	streamer.fromManifest = true
	streamer.recordedChecksum = fixtureSegmentCRC32C
	streamer.pathOf = func(n int) string {
		return stubQuerySegmentPath(fixturePartition+1, n)
	}

	report, err := newTestSegValidator(t, streamer).Validate(t.Context(), CheckAll)
	require.NoError(t, err)
	require.False(t, report.Failed(), msgValidateIssues, report.Issues)
}

func TestSegValidator_BrokenRecordIsLocated(t *testing.T) {
	t.Parallel()

	payload := decodeSegmentHex(t, fixtureSegmentHex)
	streamer := newStubStreamer(payload, 1)
	streamer.openFunc = func(string) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(breakSegment(payload))), nil
	}

	report, err := newTestSegValidator(t, streamer).Validate(t.Context(), CheckAll)
	require.NoError(t, err)
	require.Len(t, report.Issues, 1)

	issue := report.Issues[0]

	assert.Equal(t, stubNS, issue.Namespace)
	assert.Equal(t, stubSegmentPath(0), issue.SegmentPath)

	// The issue points at the first record.
	assert.Zero(t, issue.RecordIndex)
	assert.Equal(t, fixtureFrameHeaderBytes, issue.Offset)

	var recordErr *segment.RecordError
	require.ErrorAs(t, issue.Err, &recordErr)

	assert.Zero(t, report.ValidSegments)
	assert.EqualValues(t, 1, report.InvalidSegments)
}

func TestSegValidator_UnreadableSegmentIsReported(t *testing.T) {
	t.Parallel()

	streamer := newStubStreamer(decodeSegmentHex(t, fixtureSegmentHex), 1)
	streamer.openFunc = func(string) (io.ReadCloser, error) {
		return nil, errOpenSegment
	}

	report, err := newTestSegValidator(t, streamer).Validate(t.Context(), CheckAll)
	require.NoError(t, err)

	require.Len(t, report.Issues, 1)
	require.ErrorIs(t, report.Issues[0].Err, errOpenSegment)

	assert.Equal(t, -1, report.Issues[0].RecordIndex, "want -1 for a segment that was never read")
}

func TestSegValidator_IssuesAreCapped(t *testing.T) {
	t.Parallel()

	const (
		segments  = 20
		maxIssues = 5
	)

	payload := decodeSegmentHex(t, fixtureSegmentHex)
	streamer := newStubStreamer(payload, segments)
	streamer.openFunc = func(string) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(breakSegment(payload))), nil
	}

	report, err := newTestSegValidator(t, streamer, WithMaxIssues(maxIssues)).
		Validate(t.Context(), CheckAll)
	require.NoError(t, err)
	require.Len(t, report.Issues, maxIssues)

	assert.EqualValues(t, segments, report.InvalidSegments)
	assert.True(t, report.Truncated())
}

func TestSegValidator_OversizedSegment(t *testing.T) {
	t.Parallel()

	streamer := newStubStreamer(nil, 1)
	streamer.openFunc = func(string) (io.ReadCloser, error) {
		return io.NopCloser(zeroReader{}), nil
	}

	report, err := newTestSegValidator(t, streamer).Validate(t.Context(), CheckAll)
	require.NoError(t, err)

	// The segment is refused as too large.
	require.Len(t, report.Issues, 1)
	require.ErrorIs(t, report.Issues[0].Err, ErrSegmentTooLarge)
}

func TestSegValidator_FullSegmentIsNotTooLarge(t *testing.T) {
	t.Parallel()

	// A full body plus its frame is the largest segment the server writes, so
	// it reaches the parser instead of being refused by its size.
	streamer := newStubStreamer(make([]byte, segment.MaxSegmentSize), 1)

	report, err := newTestSegValidator(t, streamer).Validate(t.Context(), CheckAll)
	require.NoError(t, err)

	// The segment is parsed and its frame refused.
	require.Len(t, report.Issues, 1)
	require.ErrorIs(t, report.Issues[0].Err, segment.ErrBadFrameMagic)
}

func TestSegValidator_SamplingDownloadsOnlyTheSample(t *testing.T) {
	t.Parallel()

	const (
		segments   = 100_000
		sampleSize = 7
	)

	streamer := newStubStreamer(decodeSegmentHex(t, fixtureSegmentHex), segments)

	report, err := newTestSegValidator(t, streamer).Validate(t.Context(), sampleSize)
	require.NoError(t, err)

	require.EqualValues(t, sampleSize, report.CheckedSegments, msgCheckedSegments)
	require.EqualValues(t, sampleSize, streamer.opened.Load(), "downloaded segments")
	assert.EqualValues(t, segments, report.TotalSegments, msgTotalSegments)
}

// A check over before the count waits for it, says so in the log, and reports
// the total once the count is done; Progress follows the run all along. A count
// over before the check is not waited for, and nothing is logged.
func TestSegValidator_WaitsForTheSegmentCount(t *testing.T) {
	t.Parallel()

	const (
		segments   = 30
		sampleSize = 10
	)

	tests := []struct {
		name       string
		sampleSize int
		gated      bool
		wantCheck  int64
	}{
		{name: runSampled, sampleSize: sampleSize, gated: true, wantCheck: sampleSize},
		{name: runFull, sampleSize: CheckAll, gated: true, wantCheck: segments},
		{name: "count over first", sampleSize: sampleSize, wantCheck: sampleSize},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			streamer := newStubStreamer(decodeSegmentHex(t, fixtureSegmentHex), segments)
			handler := newSignalHandler(slog.LevelInfo, msgWaitingForCount)
			v := newTestSegValidator(t, streamer, WithLogger(slog.New(handler)))

			gate := make(chan struct{})
			if tt.gated {
				streamer.countGate = gate
			}

			// Progress is read all along the run, which is what it is for.
			validated := make(chan struct{})
			polled := make(chan struct{})

			go func() {
				defer close(polled)

				for {
					select {
					case <-validated:
						return
					default:
						_ = v.Progress()
					}
				}
			}()

			// The count is let finish once the validator said it waits for
			// it, which it says only after every segment is checked. A
			// validator that never says so is let go after a while, so the
			// test fails instead of hanging.
			midRun := make(chan models.ValidationProgress, 1)

			if tt.gated {
				go func() {
					defer close(gate)

					select {
					case <-handler.logged:
						midRun <- v.Progress()
					case <-time.After(testTimeout):
						close(midRun)
					}
				}()
			}

			report, err := v.Validate(t.Context(), tt.sampleSize)
			close(validated)
			<-polled
			require.NoError(t, err)

			assert.EqualValues(t, segments, report.TotalSegments, msgTotalSegments)
			assert.Equal(t, tt.wantCheck, report.CheckedSegments, msgCheckedSegments)
			assert.InDelta(t, 100, v.Progress().Pct, 0, msgRunOver)

			if !tt.gated {
				assert.Zero(t, handler.times.Load(), "a count over first was waited for")

				return
			}

			p, logged := <-midRun
			require.True(t, logged, msgWaitNotLogged)
			assert.Equal(t, tt.wantCheck, p.CheckedSegments, "segments checked while waiting")
			assert.False(t, p.CountDone, "count over while waited for")
			assert.Less(t, p.Pct, float64(100), "progress while waiting")
		})
	}
}

// A run canceled while it waits for the count is canceled, not reported.
func TestSegValidator_CanceledWhileWaitingForTheCount(t *testing.T) {
	t.Parallel()

	gate := make(chan struct{})
	defer close(gate)

	streamer := newStubStreamer(decodeSegmentHex(t, fixtureSegmentHex), 30)
	streamer.countGate = gate

	handler := newSignalHandler(slog.LevelInfo, msgWaitingForCount)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	// The run is canceled once the validator said it waits for the count,
	// or after a while, so the test fails instead of hanging.
	logged := make(chan bool, 1)

	go func() {
		defer cancel()

		select {
		case <-handler.logged:
			logged <- true
		case <-time.After(testTimeout):
			logged <- false
		}
	}()

	_, err := newTestSegValidator(t, streamer, WithLogger(slog.New(handler))).Validate(ctx, 10)
	require.ErrorIs(t, err, context.Canceled)
	assert.True(t, <-logged, msgWaitNotLogged)
}

// A count that fails, or a streamer that does not count, leaves the total
// unknown, and the run still reports what it checked.
func TestSegValidator_TotalUnknown(t *testing.T) {
	t.Parallel()

	const segments = 5

	tests := []struct {
		name       string
		sampleSize int
		countErr   error
		noCount    bool
		wantCheck  int64
		// wantWarned is the number of times the failed count is logged.
		wantWarned int64
	}{
		{
			name: runFull, sampleSize: CheckAll, countErr: errors.New(countFailureMessage),
			wantCheck: segments, wantWarned: 1,
		},
		{
			name: runSampled, sampleSize: 2, countErr: errors.New(countFailureMessage),
			wantCheck: 2, wantWarned: 1,
		},
		{name: "streamer not counting", sampleSize: 2, noCount: true, wantCheck: 2, wantWarned: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			streamer := newStubStreamer(decodeSegmentHex(t, fixtureSegmentHex), segments)
			streamer.countErr = tt.countErr
			streamer.noCount = tt.noCount

			handler := newSignalHandler(slog.LevelWarn, msgCountFailed)

			v := newTestSegValidator(t, streamer, WithLogger(slog.New(handler)))

			report, err := v.Validate(t.Context(), tt.sampleSize)
			require.NoError(t, err)

			assert.Equal(t, tt.wantWarned, handler.times.Load(), "failed count logged")

			// A run that is over is over, whatever became of its count.
			p := v.Progress()
			assert.True(t, p.CountDone, msgCountDone)
			assert.InDelta(t, 100, p.Pct, 0, msgRunOver)

			assert.EqualValues(t, models.UnknownTotalSegments, report.TotalSegments, msgTotalSegments)
			assert.Equal(t, tt.wantCheck, report.CheckedSegments, msgCheckedSegments)
			assert.False(t, report.Failed(), "an unknown total fails the report")
		})
	}
}

func TestSegValidator_ProgressBeforeAndAfterARun(t *testing.T) {
	t.Parallel()

	const (
		segments   = 8
		sampleSize = 3
	)

	v := newTestSegValidator(t, newStubStreamer(decodeSegmentHex(t, fixtureSegmentHex), segments))

	assert.Equal(t, models.ValidationProgress{}, v.Progress(), "progress before a run")

	_, err := v.Validate(t.Context(), sampleSize)
	require.NoError(t, err)

	p := v.Progress()
	assert.EqualValues(t, sampleSize, p.CheckedSegments, msgCheckedSegments)
	assert.EqualValues(t, segments, p.SegmentsCounted, "segments counted")
	assert.InDelta(t, 100, p.Pct, 0, msgRunOver)
}

// A sampled run over a backup on disk reports every segment the backup holds
// as its total, and the sample as what it checked.
func TestSegValidator_SampledRunOnDiskReportsTheBackupSize(t *testing.T) {
	t.Parallel()

	const (
		backupID   = "527139337"
		partitions = 6
		perPart    = 5
		sampleSize = 5
	)

	root := t.TempDir()
	segment := decodeSegmentHex(t, fixtureSegmentHex)
	data := diskStreamDir(root, backupID, "data")

	for p := range partitions {
		dir := filepath.Join(data, fmt.Sprintf("p%d", p))
		require.NoError(t, os.MkdirAll(dir, 0o750), "create partition directory")

		for i := range perPart {
			name := filepath.Join(dir, fmt.Sprintf("7-%010d-%06x.seg", p*100+i, p))
			require.NoError(t, os.WriteFile(name, segment, 0o600), "write segment")
		}
	}

	writeCommitRecord(t, root, backupID, diskNamespace)

	streamer, err := streamers.NewLocal(root, backupID)
	require.NoError(t, err)

	report, err := newTestSegValidator(t, streamer).Validate(t.Context(), sampleSize)
	require.NoError(t, err)

	assert.EqualValues(t, partitions*perPart, report.TotalSegments, msgTotalSegments)
	assert.EqualValues(t, sampleSize, report.CheckedSegments, msgCheckedSegments)
}

func TestProgressOf(t *testing.T) {
	t.Parallel()

	countErr := errors.New(countFailureMessage)

	tests := []struct {
		name       string
		checked    int64
		sampleSize int
		stats      streamers.Stats
		want       models.ValidationProgress
	}{
		{
			name:       "nothing known yet",
			sampleSize: CheckAll,
			want:       models.ValidationProgress{},
		},
		{
			name:       "sample checked half, count a quarter",
			checked:    5,
			sampleSize: 10,
			stats:      streamers.Stats{SegmentsCounted: 40, DirectoriesToCount: 8, DirectoriesCounted: 2},
			want: models.ValidationProgress{
				CheckedSegments: 5, SegmentsToCheck: 10, CheckedPct: 50,
				SegmentsCounted: 40, DirectoriesToCount: 8, DirectoriesCounted: 2, CountedPct: 25,
				Pct: 25,
			},
		},
		{
			// Drawn from the manifests, a sample may hold segments the
			// storage lost, so it is not capped by the count.
			name:       "a sample is not capped by the count",
			checked:    3,
			sampleSize: 10,
			stats: streamers.Stats{
				SegmentsCounted: 4, SegmentsEstimate: 4, DirectoriesToCount: 2, DirectoriesCounted: 2, CountDone: true,
			},
			want: models.ValidationProgress{
				CheckedSegments: 3, SegmentsToCheck: 10, CheckedPct: 30,
				SegmentsCounted: 4, DirectoriesToCount: 2, DirectoriesCounted: 2, CountedPct: 100,
				CountDone: true, Pct: 30,
			},
		},
		{
			name:       "full run before any directory is counted",
			checked:    7,
			sampleSize: CheckAll,
			stats:      streamers.Stats{DirectoriesToCount: 10},
			want:       models.ValidationProgress{CheckedSegments: 7, DirectoriesToCount: 10},
		},
		{
			name:       "full run checks what the streamer estimates until the count is done",
			checked:    30,
			sampleSize: CheckAll,
			stats: streamers.Stats{
				SegmentsCounted: 30, SegmentsEstimate: 300, DirectoriesToCount: 10, DirectoriesCounted: 1,
			},
			want: models.ValidationProgress{
				CheckedSegments: 30, SegmentsToCheck: 300, SegmentsToCheckEstimated: true, CheckedPct: 10,
				SegmentsCounted: 30, DirectoriesToCount: 10, DirectoriesCounted: 1, CountedPct: 10,
				Pct: 10,
			},
		},
		{
			name:       "full run after the count is done",
			checked:    1,
			sampleSize: CheckAll,
			stats: streamers.Stats{
				SegmentsCounted: 3, SegmentsEstimate: 3, DirectoriesToCount: 1, DirectoriesCounted: 1, CountDone: true,
			},
			want: models.ValidationProgress{
				CheckedSegments: 1, SegmentsToCheck: 3, SegmentsToCheckEstimated: true, CheckedPct: 33.33,
				SegmentsCounted: 3, DirectoriesToCount: 1, DirectoriesCounted: 1, CountedPct: 100,
				CountDone: true, Pct: 33.33,
			},
		},
		{
			name:       "full run estimating what its failed count did not get through",
			checked:    30,
			sampleSize: CheckAll,
			stats: streamers.Stats{
				SegmentsCounted: 30, SegmentsEstimate: 300, DirectoriesToCount: 10, DirectoriesCounted: 1,
				CountDone: true, CountErr: countErr,
			},
			want: models.ValidationProgress{
				CheckedSegments: 30, SegmentsToCheck: 300, SegmentsToCheckEstimated: true, CheckedPct: 10,
				SegmentsCounted: 30, DirectoriesToCount: 10, DirectoriesCounted: 1, CountedPct: 100,
				CountDone: true, Pct: 10,
			},
		},
		{
			name:       "a run nearly done is not done",
			checked:    999_950,
			sampleSize: CheckAll,
			stats: streamers.Stats{
				SegmentsCounted: 1_000_000, SegmentsEstimate: 1_000_000, DirectoriesToCount: 1, DirectoriesCounted: 1,
				CountDone: true,
			},
			want: models.ValidationProgress{
				CheckedSegments: 999_950, SegmentsToCheck: 1_000_000, SegmentsToCheckEstimated: true,
				CheckedPct: 99.99, SegmentsCounted: 1_000_000, DirectoriesToCount: 1, DirectoriesCounted: 1,
				CountedPct: 100, CountDone: true, Pct: 99.99,
			},
		},
		{
			name:       "full run whose count failed",
			checked:    2,
			sampleSize: CheckAll,
			stats:      streamers.Stats{SegmentsCounted: 1, DirectoriesToCount: 4, CountDone: true, CountErr: countErr},
			want: models.ValidationProgress{
				CheckedSegments: 2, SegmentsCounted: 1, DirectoriesToCount: 4, CountedPct: 100,
				CountDone: true,
			},
		},
		{
			name:       "named segments are exact and missing ones do not exceed 100",
			checked:    6,
			sampleSize: CheckAll,
			stats: streamers.Stats{
				Named: true, Segments: 6, SegmentsCounted: 5, SegmentsEstimate: 5,
				DirectoriesToCount: 1, DirectoriesCounted: 1, CountDone: true,
			},
			want: models.ValidationProgress{
				CheckedSegments: 6, SegmentsToCheck: 6, CheckedPct: 100,
				SegmentsCounted: 5, DirectoriesToCount: 1, DirectoriesCounted: 1, CountedPct: 100,
				CountDone: true, Pct: 100,
			},
		},
		{
			name:       "a run naming nothing has nothing to check",
			sampleSize: 10,
			stats:      streamers.Stats{Named: true, CountDone: true},
			want:       models.ValidationProgress{CheckedPct: 100, CountedPct: 100, CountDone: true, Pct: 100},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, progressOf(tt.checked, tt.sampleSize, &tt.stats))
		})
	}
}

func TestSegValidator_MissingSegmentOfAManifest(t *testing.T) {
	t.Parallel()

	streamer := newStubStreamer(decodeSegmentHex(t, fixtureSegmentHex), 2)
	streamer.fromManifest = true
	streamer.recordedChecksum = fixtureSegmentCRC32C
	streamer.missing = map[string]bool{stubSegmentPath(1): true}

	report, err := newTestSegValidator(t, streamer).Validate(t.Context(), CheckAll)
	require.NoError(t, err)

	m := report.Manifests

	// One missing segment out of two checked.
	require.EqualValues(t, 1, m.MissingSegments)
	require.EqualValues(t, 1, m.Problems)
	require.EqualValues(t, 2, m.CheckedSegments)

	// The missing segment and the manifest naming it.
	require.Len(t, m.Issues, 1)
	require.Equal(t, stubSegmentPath(1), m.Issues[0].SegmentPath)
	require.Equal(t, stubManifestPath(1), m.Issues[0].ManifestPath)

	assert.ErrorIs(t, m.Issues[0].Err, streamers.ErrSegmentMissing)
}

func TestSegValidator_SizeMismatchAgainstAManifest(t *testing.T) {
	t.Parallel()

	streamer := newStubStreamer(decodeSegmentHex(t, fixtureSegmentHex), 1)
	streamer.fromManifest = true
	streamer.recordedSize = fixtureSegmentBytes * 2

	report, err := newTestSegValidator(t, streamer).Validate(t.Context(), CheckAll)
	require.NoError(t, err)

	require.EqualValues(t, 1, report.Manifests.Problems)
	require.Zero(t, report.Manifests.MissingSegments)

	require.Len(t, report.Issues, 1)
	require.ErrorIs(t, report.Issues[0].Err, ErrSizeMismatch)
}

func TestSegValidator_SizeIsOnlyCheckedAgainstAManifest(t *testing.T) {
	t.Parallel()

	// A segment found by listing carries the size the listing reported, which
	// is the size it has: there is nothing to compare it against.
	streamer := newStubStreamer(decodeSegmentHex(t, fixtureSegmentHex), 1)
	streamer.recordedSize = fixtureSegmentBytes * 2

	report, err := newTestSegValidator(t, streamer).Validate(t.Context(), CheckAll)
	require.NoError(t, err)
	require.False(t, report.Failed(), msgValidateIssues, report.Issues)
}

func TestSegValidator_SegmentAgainstItsManifest(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		giveChecksum string
		giveCount    int64
		// wantErr is nil for a segment matching its manifest.
		wantErr error
	}{
		{
			name:         "matching checksum and record count",
			giveChecksum: fixtureSegmentCRC32C,
			giveCount:    1,
		},
		{
			// The checksum is hexadecimal, and its case does not matter.
			name:         "checksum in upper case",
			giveChecksum: strings.ToUpper(fixtureSegmentCRC32C),
		},
		{
			// A record count is not recorded by every manifest.
			name:         "checksum without record count",
			giveChecksum: fixtureSegmentCRC32C,
		},
		{
			// The server takes an empty checksum for a zero.
			name:    "empty checksum",
			wantErr: ErrChecksumMismatch,
		},
		{
			name:         "checksum of another segment",
			giveChecksum: "deadbeef",
			wantErr:      ErrChecksumMismatch,
		},
		{
			// The server checks CRC-32C whatever algorithm the manifest
			// declares, so a CRC-32 of the right bytes is still a mismatch.
			name:         "IEEE CRC-32 of the segment",
			giveChecksum: fixtureSegmentCRC32,
			wantErr:      ErrChecksumMismatch,
		},
		{
			name:         "more records recorded than the segment holds",
			giveChecksum: fixtureSegmentCRC32C,
			giveCount:    2,
			wantErr:      ErrRecordCountMismatch,
		},
		{
			name:         "negative record count",
			giveChecksum: fixtureSegmentCRC32C,
			giveCount:    -1,
			wantErr:      ErrRecordCountMismatch,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			streamer := newStubStreamer(decodeSegmentHex(t, fixtureSegmentHex), 1)
			streamer.fromManifest = true
			streamer.recordedChecksum = tt.giveChecksum
			streamer.recordedCount = tt.giveCount

			report, err := newTestSegValidator(t, streamer).Validate(t.Context(), CheckAll)
			require.NoError(t, err)

			if tt.wantErr == nil {
				require.False(t, report.Failed(), "Validate() reported issues: %+v, %+v",
					report.Issues, report.Manifests.Issues)

				return
			}

			require.Len(t, report.Issues, 1)
			require.ErrorIs(t, report.Issues[0].Err, tt.wantErr)

			// The mismatch is reported against the manifest.
			assert.EqualValues(t, 1, report.Manifests.Problems)
			assert.Len(t, report.Manifests.Issues, 1)
		})
	}
}

func TestSegValidator_ManifestIssuesOfTheStreamerAreReported(t *testing.T) {
	t.Parallel()

	streamer := newStubStreamer(decodeSegmentHex(t, fixtureSegmentHex), 1)
	streamer.stats = streamers.Stats{
		ManifestIssues: []streamers.ManifestIssue{{
			Err:       streamers.ErrManifestUnusable,
			Namespace: stubNS,
			Path:      stubManifestPath(0),
		}},
		ManifestsFound:  4,
		ManifestsRead:   3,
		ManifestsFailed: 1,
	}

	report, err := newTestSegValidator(t, streamer).Validate(t.Context(), CheckAll)
	require.NoError(t, err)

	m := report.Manifests

	require.EqualValues(t, 4, m.Total)
	require.EqualValues(t, 3, m.Checked)
	require.EqualValues(t, 1, m.Problems)

	// The unusable manifest.
	require.Len(t, m.Issues, 1)
	require.Equal(t, stubManifestPath(0), m.Issues[0].ManifestPath)

	assert.True(t, report.Failed(), "want a backup whose manifest could not be read to fail")
}

func TestSegValidator_UnrecordedSegmentsAreReported(t *testing.T) {
	t.Parallel()

	const segments = 3

	streamer := newStubStreamer(decodeSegmentHex(t, fixtureSegmentHex), segments)
	streamer.unrecorded = true

	report, err := newTestSegValidator(t, streamer).Validate(t.Context(), CheckAll)
	require.NoError(t, err)

	m := report.Manifests

	// The segments no manifest names.
	require.EqualValues(t, segments, m.Unrecorded)
	require.Len(t, m.UnrecordedExamples, segments)

	assert.Contains(t, m.UnrecordedExamples, stubSegmentPath(0))

	// They were read like any other segment, and a backup can hold them and
	// still restore, so they are reported rather than failed.
	assert.EqualValues(t, segments, report.CheckedSegments)
	assert.EqualValues(t, segments, report.ValidSegments)

	assert.False(t, report.Failed(), "want segments nothing recorded to be reported and not failed")
}

func TestSegValidator_UnrecordedExamplesAreCapped(t *testing.T) {
	t.Parallel()

	const maxIssues = 4

	streamer := newStubStreamer(decodeSegmentHex(t, fixtureSegmentHex), 20)
	streamer.unrecorded = true

	report, err := newTestSegValidator(t, streamer, WithMaxIssues(maxIssues)).
		Validate(t.Context(), CheckAll)
	require.NoError(t, err)

	// 20 counted and maxIssues named.
	require.EqualValues(t, 20, report.Manifests.Unrecorded)
	require.Len(t, report.Manifests.UnrecordedExamples, maxIssues)
}

func TestSegValidator_NoSegments(t *testing.T) {
	t.Parallel()

	streamer := newStubStreamer(nil, 0)

	_, err := newTestSegValidator(t, streamer).Validate(t.Context(), CheckAll)
	require.ErrorIs(t, err, ErrNoSegments)
}

func TestSegValidator_BackupOfANamespaceThatHeldNoRecords(t *testing.T) {
	t.Parallel()

	// The manifests of the backup were read and recorded no segment, which is
	// what backing up an empty namespace writes. There is nothing wrong with
	// it, and the run says so instead of refusing to report on it.
	streamer := newStubStreamer(nil, 0)
	streamer.stats = streamers.Stats{Namespaces: 1, ManifestsFound: 4096, ManifestsRead: 4096}

	report, err := newTestSegValidator(t, streamer).Validate(t.Context(), 10_000)
	require.NoError(t, err)

	assert.False(t, report.Failed(), msgReport, report)

	// No segment checked and every manifest read.
	assert.Zero(t, report.CheckedSegments)
	assert.EqualValues(t, 4096, report.Manifests.Checked)
}

// TestSegValidator_EmptyNamespaceOnDisk runs a validator over a whole backup of
// a namespace that held no records, rather than over a stub: nothing was
// written but the manifests, each of them recording no segment.
func TestSegValidator_EmptyNamespaceOnDisk(t *testing.T) {
	t.Parallel()

	const (
		backupID   = "527139336"
		partitions = 8
	)

	root := t.TempDir()
	manifests := diskStreamDir(root, backupID, "manifest")

	require.NoError(t, os.MkdirAll(manifests, 0o750), "create manifest directory")

	for p := range partitions {
		body := fmt.Sprintf(`{"backup_id":%q,"namespace":%q,"partition_id":%d,"format_version":1,`+
			`"checksum_algorithm":"crc32c","entry_count":0,"segments":[],"partition_complete":true}`,
			backupID, diskNamespace, p)

		name := filepath.Join(manifests, fmt.Sprintf("%d-7-0000181197010-%06x.json", p, p))
		require.NoError(t, os.WriteFile(name, []byte(body), 0o600), "write manifest")
	}

	writeCommitRecord(t, root, backupID, diskNamespace)

	streamer, err := streamers.NewLocal(root, backupID)
	require.NoError(t, err)

	report, err := newTestSegValidator(t, streamer).Validate(t.Context(), 10_000)
	require.NoError(t, err)

	// A backup holding no segment passes.
	require.False(t, report.Failed(), msgReport, report)
	require.Zero(t, report.CheckedSegments)

	assert.EqualValues(t, partitions, report.Manifests.Checked)

	// A backup id nothing was written under is still the one thing there is
	// nothing to report about.
	missing, err := streamers.NewLocal(root, "nosuchbackup")
	require.NoError(t, err)

	_, err = newTestSegValidator(t, missing).Validate(t.Context(), 10_000)
	require.ErrorIs(t, err, ErrNoSegments)
}

func TestSegValidator_NoSegmentsButUnreadableManifests(t *testing.T) {
	t.Parallel()

	// A backup whose manifests are all unreadable and whose data directories
	// hold nothing is a broken backup, not a missing one, and what the run
	// found out about it must not be thrown away with an error.
	streamer := newStubStreamer(nil, 0)
	streamer.stats = streamers.Stats{
		ManifestIssues: []streamers.ManifestIssue{{
			Err:       streamers.ErrManifestUnusable,
			Namespace: stubNS,
			Path:      stubManifestPath(0),
		}},
		ManifestsFound:  1,
		ManifestsFailed: 1,
	}

	report, err := newTestSegValidator(t, streamer).Validate(t.Context(), CheckAll)
	require.NoError(t, err)

	// No segment checked and the unreadable manifest reported.
	require.Zero(t, report.CheckedSegments)
	require.EqualValues(t, 1, report.Manifests.Problems)

	assert.True(t, report.Failed(), "want a backup whose manifests cannot be read to fail")
}

func TestSegValidator_StreamFails(t *testing.T) {
	t.Parallel()

	streamer := newStubStreamer(nil, 0)
	streamer.streamErr = errOpenSegment

	_, err := newTestSegValidator(t, streamer).Validate(t.Context(), CheckAll)
	require.ErrorIs(t, err, errOpenSegment)
}

func TestSegValidator_ContextCancelled(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	streamer := newStubStreamer(decodeSegmentHex(t, fixtureSegmentHex), 1_000_000)

	_, err := newTestSegValidator(t, streamer).Validate(ctx, CheckAll)
	require.ErrorIs(t, err, context.Canceled)
}

func TestNewSegValidatorValidation(t *testing.T) {
	t.Parallel()

	_, err := NewSegValidator(nil)
	require.Error(t, err)

	streamer := newStubStreamer(nil, 0)

	v, err := NewSegValidator(streamer, WithLogger(nil), WithParallel(0), WithMaxIssues(0))
	require.NoError(t, err)

	// Options out of range do not change the defaults.
	assert.NotNil(t, v.logger)
	assert.GreaterOrEqual(t, v.parallel, 1)
	assert.Equal(t, defaultMaxIssues, v.maxIssues)
}

// errReader fails partway through a segment, which is what a storage that
// stops answering in the middle of a download looks like.
type errReader struct{ err error }

func (r errReader) Read([]byte) (int, error) {
	return 0, r.err
}

func TestSegValidator_SegmentReadFails(t *testing.T) {
	t.Parallel()

	errRead := errors.New("connection reset")

	streamer := newStubStreamer(decodeSegmentHex(t, fixtureSegmentHex), 1)
	streamer.openFunc = func(string) (io.ReadCloser, error) {
		return io.NopCloser(errReader{err: errRead}), nil
	}

	// A download that dies halfway is what is wrong with that segment, not a
	// reason to abandon the run.
	report, err := newTestSegValidator(t, streamer).Validate(t.Context(), CheckAll)
	require.NoError(t, err)

	require.Len(t, report.Issues, 1)
	require.ErrorIs(t, report.Issues[0].Err, errRead)

	// Nothing was parsed, so the failure points at no record in particular.
	assert.Equal(t, models.UnknownRecordIndex, report.Issues[0].RecordIndex)

	assert.EqualValues(t, 1, report.InvalidSegments)
	assert.Zero(t, report.ValidSegments)
}

func TestSegValidator_StreamerManifestIssuesAreCapped(t *testing.T) {
	t.Parallel()

	const maxIssues = 1

	streamer := newStubStreamer(decodeSegmentHex(t, fixtureSegmentHex), 1)
	streamer.stats = streamers.Stats{
		ManifestIssues: []streamers.ManifestIssue{
			{Err: streamers.ErrManifestUnusable, Namespace: stubNS, Path: stubManifestPath(0)},
			{Err: streamers.ErrManifestUnusable, Namespace: stubNS, Path: stubManifestPath(1)},
		},
		ManifestsFound:  2,
		ManifestsFailed: 2,
	}

	report, err := newTestSegValidator(t, streamer, WithMaxIssues(maxIssues)).
		Validate(t.Context(), CheckAll)
	require.NoError(t, err)

	m := report.Manifests

	// maxIssues problems described and 2 counted.
	require.Len(t, m.Issues, maxIssues)
	require.EqualValues(t, 2, m.Problems)

	assert.True(t, m.Truncated(), "want a report describing fewer problems than it counted")
}

func TestNewSegValidator_Options(t *testing.T) {
	t.Parallel()

	const (
		parallel  = 3
		maxIssues = 7
	)

	logger := slog.New(slog.DiscardHandler)

	v, err := NewSegValidator(newStubStreamer(nil, 0),
		WithLogger(logger), WithParallel(parallel), WithMaxIssues(maxIssues))
	require.NoError(t, err)

	assert.Same(t, logger, v.logger, "WithLogger() did not set the logger")
	assert.Equal(t, parallel, v.parallel)
	assert.Equal(t, maxIssues, v.maxIssues)
}

func TestSegValidator_ContextCancelledMidRun(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	streamer := newStubStreamer(decodeSegmentHex(t, fixtureSegmentHex), 1_000_000)
	// A run canceled once it is under way stops where it is instead of
	// walking the rest of the backup.
	streamer.openFunc = func(string) (io.ReadCloser, error) {
		cancel()

		return io.NopCloser(bytes.NewReader(streamer.payload)), nil
	}

	_, err := newTestSegValidator(t, streamer, WithParallel(1)).Validate(ctx, CheckAll)
	require.ErrorIs(t, err, context.Canceled)

	assert.LessOrEqual(t, streamer.opened.Load(), int64(1_000),
		"downloaded segments after the run was canceled, want it to stop")
}

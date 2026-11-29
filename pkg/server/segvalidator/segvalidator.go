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

// Package segvalidator proves that an Aerospike server side backup can be read.
// Segments come from a streamers.Streamer, which owns the layout of the storage
// they live in and hands them over either all of them or a random sample, and
// each one is parsed record by record, because a segment that parses is a
// segment a restore can consume.
//
// A segment named by a manifest is checked against what the manifest records:
// one that the storage no longer holds, or that is not the size it was written
// with, is a broken backup even though nothing failed to parse.
//
// A backup is terabytes spread over billions of segments, so nothing here
// scales with their number. Segments are checked as the streamer names them and
// nothing but the segment being parsed is held.
package segvalidator

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"log/slog"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/aerospike/backup-go/errclass"
	"github.com/aerospike/backup-go/pkg/server/segvalidator/models"
	"github.com/aerospike/backup-go/pkg/server/segvalidator/segment"
	"github.com/aerospike/backup-go/pkg/server/segvalidator/streamers"
	"golang.org/x/sync/errgroup"
)

// CheckAll can be passed as the sampleSize argument of Validate to check every
// segment of a backup instead of a random sample.
const CheckAll = 0

// segmentSizeLimit is the hard upper bound of a single segment object. The
// server refuses to fetch anything larger for a restore, whatever its frame
// says, so anything above it cannot be a valid segment.
const segmentSizeLimit = segment.MaxSegmentSize

// defaultMaxIssues is the number of failures a report describes before it
// starts counting them only.
const defaultMaxIssues = 1000

var (
	// ErrNoSegments is returned when a run found nothing at all under the
	// backup id: no namespace, no manifest and no segment, which is what a
	// backup id that does not exist looks like. A backup that holds no segment
	// because the namespace held no records is reported, not refused.
	ErrNoSegments = fmt.Errorf("%w: no segments found for backup", errclass.ErrNotFound)
	// ErrSegmentTooLarge is returned for a segment bigger than the server
	// fetches for a restore.
	ErrSegmentTooLarge = fmt.Errorf("%w: segment is too large", errclass.ErrCorruptData)
	// ErrSizeMismatch is returned for a segment whose stored size is not the
	// one its manifest records.
	ErrSizeMismatch = fmt.Errorf("%w: segment size does not match the manifest",
		errclass.ErrCorruptData)
	// ErrChecksumMismatch is returned for a segment whose bytes do not
	// checksum to what its manifest records. It is the only check that catches
	// a segment whose contents rotted without its structure breaking.
	ErrChecksumMismatch = fmt.Errorf("%w: segment checksum does not match the manifest",
		errclass.ErrCorruptData)
	// ErrRecordCountMismatch is returned for a segment that parses, but holds a
	// different number of records than its manifest records.
	ErrRecordCountMismatch = fmt.Errorf("%w: segment record count does not match the manifest",
		errclass.ErrCorruptData)
)

// castagnoliTable computes the CRC-32C the server checksums segments with.
var castagnoliTable = crc32.MakeTable(crc32.Castagnoli)

// Streamer names the segments of one backup and opens them. It is what a
// streamers.Streamer does, named here because this is where it is used.
type Streamer interface {
	// BackupID is the backup the streamer covers.
	BackupID() string
	// StreamAll sends every segment of the backup to out and closes it.
	StreamAll(ctx context.Context, out chan<- streamers.Segment) error
	// StreamSample sends n segments picked at random to out and closes it.
	StreamSample(ctx context.Context, n int, out chan<- streamers.Segment) error
	// OpenSegment downloads the payload of one segment.
	OpenSegment(ctx context.Context, seg *streamers.Segment) (io.ReadCloser, error)
	// Stats is what the streamer learned about the backup on its way. It is
	// safe to call while streaming goes on.
	//
	// Both ways of streaming also count the segments the backup holds, and
	// return once the count is over, which Stats reports with
	// SegmentsCounted, CountDone and CountErr. A streamer that does not count
	// returns with CountDone unset: the run then takes its count as not done,
	// with streamers.ErrNotCounted, and the report gives the total as
	// models.UnknownTotalSegments.
	Stats() streamers.Stats
}

// SegValidator validates the contents of a backup.
type SegValidator struct {
	streamer Streamer
	logger   *slog.Logger

	// bufPool recycles the per-segment read buffers. Segments are bounded by
	// segmentSizeLimit, so the pool holds at most parallel buffers of that size.
	bufPool sync.Pool

	// parallel bounds the number of segments checked at once.
	parallel int
	// maxIssues bounds the number of issues a report carries.
	maxIssues int

	// current is the run going on, or the last one, which Progress reports
	// on.
	current atomic.Pointer[runProgress]
}

// runProgress is what Progress needs of a run.
type runProgress struct {
	collector  *collector
	sampleSize int
	// streamed is set once the streamer returned, and over once the run is.
	streamed atomic.Bool
	over     atomic.Bool
}

// Option configures a SegValidator.
type Option func(*SegValidator)

// WithLogger sets the logger. A nil logger is ignored.
func WithLogger(logger *slog.Logger) Option {
	return func(v *SegValidator) {
		if logger != nil {
			v.logger = logger
		}
	}
}

// WithParallel sets the number of segments checked at once. Values below one
// are ignored.
func WithParallel(n int) Option {
	return func(v *SegValidator) {
		if n > 0 {
			v.parallel = n
		}
	}
}

// WithMaxIssues sets the number of failures a report describes. The ones beyond
// it are still counted. Values below one are ignored.
func WithMaxIssues(n int) Option {
	return func(v *SegValidator) {
		if n > 0 {
			v.maxIssues = n
		}
	}
}

// NewSegValidator creates a validator reading its segments from streamer, which
// covers the one backup the validator checks. By default it checks as many
// segments at once as the machine has CPUs and logs nothing.
func NewSegValidator(streamer Streamer, opts ...Option) (*SegValidator, error) {
	if streamer == nil {
		return nil, fmt.Errorf("%w: streamer must not be nil", errclass.ErrInvalidConfig)
	}

	v := &SegValidator{
		streamer: streamer,
		// nil-safe default, so a missing logger never panics.
		logger:    slog.New(slog.DiscardHandler),
		parallel:  max(runtime.NumCPU(), 1),
		maxIssues: defaultMaxIssues,
		bufPool: sync.Pool{
			New: func() any { return new(bytes.Buffer) },
		},
	}

	for _, opt := range opts {
		opt(v)
	}

	return v, nil
}

// Validate checks the backup the streamer covers.
//
// If sampleSize is CheckAll, every segment of the backup is parsed. Otherwise
// the streamer picks sampleSize segments at random and only those are
// downloaded, which is what keeps a spot check of a backup of any size from
// downloading more than its sample.
//
// Either way the segments the backup holds are counted by listing the data
// directories of the streams a restore reads alongside the check, so the
// report tells how big the backup is next to how much of it was checked. That
// listing is the part of a sampled run that grows with the backup. A check over
// before the count waits for it and logs that it does. A count the storage
// refuses does not fail the run: the report then gives the total as
// models.UnknownTotalSegments.
//
// Progress follows the run while it goes on. A SegValidator runs one Validate
// at a time: the streamer counts for one run, and a run that starts clears
// what the one before it counted.
//
// Anything wrong with a segment is recorded in the report rather than aborting
// the run; only a canceled context and a storage that stops answering stop it
// early.
func (v *SegValidator) Validate(
	ctx context.Context, sampleSize int,
) (*models.ValidationReport, error) {
	c := newCollector(v.maxIssues)

	// The streamer fills a channel a pool of workers drains, so a slow check
	// throttles the streaming instead of letting segments pile up in memory.
	segments := make(chan streamers.Segment, v.parallel)

	run := &runProgress{collector: c, sampleSize: sampleSize}
	v.current.Store(run)

	defer run.over.Store(true)

	g, gctx := errgroup.WithContext(ctx)

	g.Go(func() error {
		defer run.streamed.Store(true)

		if sampleSize <= CheckAll {
			return v.streamer.StreamAll(gctx, segments)
		}

		return v.streamer.StreamSample(gctx, sampleSize, segments)
	})

	var checkers sync.WaitGroup

	for range v.parallel {
		checkers.Add(1)

		g.Go(func() error {
			defer checkers.Done()

			for seg := range segments {
				v.checkSegment(gctx, &seg, c)

				if err := gctx.Err(); err != nil {
					return err
				}
			}

			return nil
		})
	}

	checkers.Wait()
	v.logPendingCount(gctx, run)

	if err := g.Wait(); err != nil {
		return nil, err
	}

	streamed := run.stats(v.streamer)

	// A run counting no segment is not a failure by itself: a namespace that
	// held no records is backed up into manifests recording nothing, and such a
	// backup reads back as well as any other. Only a run that came back having
	// found nothing whatsoever has nothing to report on.
	if foundNothing(c.checkedSegments.Load(), &streamed) {
		return nil, fmt.Errorf("%w: %s", ErrNoSegments, v.streamer.BackupID())
	}

	report := c.report(v.streamer.BackupID(), &streamed)

	if err := streamed.CountErr; err != nil {
		v.logger.WarnContext(ctx, "failed to count the segments of the backup, the total is unknown",
			slog.String("backupId", report.BackupID),
			slog.Any("error", err),
		)
	}

	if err := report.Commit.Refusal; err != nil {
		v.logger.WarnContext(ctx, "a restore would refuse the backup",
			slog.String("backupId", report.BackupID),
			slog.Any("error", err),
		)
	}

	return report, nil
}

// logPendingCount logs that the segments are checked while the streamer is
// still counting the segments of the backup, so that a run waiting for the
// count is not mistaken for a stuck one. It logs nothing when the count is
// already over, the streamer returned without counting, or the run failed.
func (v *SegValidator) logPendingCount(ctx context.Context, run *runProgress) {
	if ctx.Err() != nil {
		return
	}

	streamed := run.stats(v.streamer)
	if streamed.CountDone {
		return
	}

	v.logger.InfoContext(ctx, "segments are checked, waiting for the total segment count",
		slog.String("backupId", v.streamer.BackupID()),
		slog.Int64("segmentsCounted", streamed.SegmentsCounted),
		slog.Int64("directoriesCounted", streamed.DirectoriesCounted),
		slog.Int64("directoriesToCount", streamed.DirectoriesToCount),
		slog.Float64("countedPct", countedPct(&streamed)),
	)
}

// Progress reports how far the run going on is, or the last run once it is
// over. It is safe to call from another goroutine while Validate runs, which is
// what it is for, and returns zero values before the first run starts. Right
// as a run starts, before its streamer clears what the last run counted, it
// may still tell the count of the last run.
func (v *SegValidator) Progress() models.ValidationProgress {
	r := v.current.Load()
	if r == nil {
		return models.ValidationProgress{}
	}

	streamed := r.stats(v.streamer)

	return progressOf(r.collector.checkedSegments.Load(), r.sampleSize, &streamed)
}

// stats is what the streamer reports of the run. A streamer that returned
// without counting never will, so its count is taken as over and not done.
func (r *runProgress) stats(streamer Streamer) streamers.Stats {
	// Whether the streamer returned is read before what it reports, so a
	// count it finished on its way out is seen whole.
	returned := r.streamed.Load()
	streamed := streamer.Stats()

	if returned && !streamed.CountDone {
		streamed.CountDone = true
		streamed.CountErr = streamers.ErrNotCounted
	}

	return streamed
}

// progressOf works out the progress of a run that checked checked segments,
// asked for sampleSize of them, from what the streamer reports.
func progressOf(checked int64, sampleSize int, streamed *streamers.Stats) models.ValidationProgress {
	p := models.ValidationProgress{
		CheckedSegments:    checked,
		SegmentsCounted:    streamed.SegmentsCounted,
		DirectoriesToCount: streamed.DirectoriesToCount,
		DirectoriesCounted: streamed.DirectoriesCounted,
		CountDone:          streamed.CountDone,
	}

	totalKnown := countSucceeded(streamed)

	// What is going to be checked is exact once every segment is named. Until
	// then a sample is as big as asked for, and a run over every segment is
	// about as big as the count says, or as the streamer estimates from the
	// directories counted so far, which it still does when the count failed.
	// A sample is not capped by the count: drawn from the manifests, it may
	// hold segments the storage lost.
	switch {
	case streamed.Named:
		p.SegmentsToCheck = streamed.Segments
	case sampleSize > CheckAll:
		p.SegmentsToCheck = int64(sampleSize)
	case totalKnown:
		p.SegmentsToCheck = streamed.SegmentsCounted
		p.SegmentsToCheckEstimated = true
	case streamed.SegmentsEstimate > 0:
		p.SegmentsToCheck = streamed.SegmentsEstimate
		p.SegmentsToCheckEstimated = true
	}

	switch {
	case p.SegmentsToCheck > 0:
		p.CheckedPct = percent(checked, p.SegmentsToCheck)
	case streamed.Named:
		// A run naming no segment has none to check.
		p.CheckedPct = maxPct
	}

	p.CountedPct = countedPct(streamed)
	p.Pct = min(p.CheckedPct, p.CountedPct)

	return p
}

// countedPct is how far the count went, as a percentage of the directories
// it lists, and maxPct once it is over.
func countedPct(streamed *streamers.Stats) float64 {
	switch {
	case streamed.CountDone:
		return maxPct
	case streamed.DirectoriesToCount > 0:
		return percent(streamed.DirectoriesCounted, streamed.DirectoriesToCount)
	default:
		return 0
	}
}

// countSucceeded reports whether the streamer counted the segments the backup
// holds in full, which makes SegmentsCounted their total.
func countSucceeded(streamed *streamers.Stats) bool {
	return streamed.CountDone && streamed.CountErr == nil
}

const (
	// maxPct is the percentage of something done.
	maxPct = 100
	// pctScale turns a ratio into a percentage, and pctPrecision keeps two
	// decimals of it.
	pctScale     = 100
	pctPrecision = 100
)

// percent is done as a percentage of total, truncated to two decimals and
// never above maxPct: a run over every segment checks the missing ones too,
// which the count of what the storage holds does not include. It is truncated,
// not rounded, so that it reaches maxPct only once done reaches total.
func percent(done, total int64) float64 {
	// Integer division truncates exactly, where a float could land just below
	// a whole hundredth.
	return min(float64(done*pctScale*pctPrecision/total)/pctPrecision, maxPct)
}

// commitReport describes the commit record the streamer read. The backup is
// validated for the restore the record itself calls for: a fuzzy backup for a
// fuzzy restore, any other for a strict one, which refuses a record not shown
// to be strict.
func commitReport(streamed *streamers.Stats) models.CommitReport {
	commit := &streamed.Commit

	// A streamer that did not read the record has nothing to say about it.
	if commit.State == 0 {
		return models.CommitReport{ChangeStreamSkipped: streamed.ChangeStreamSkipped}
	}

	strict := !commit.Fuzzy()

	return models.CommitReport{
		Refusal:             commit.Refusal(strict),
		Path:                commit.Path,
		State:               commit.State.String(),
		Status:              commit.Status,
		BackupPolicy:        commit.BackupPolicy,
		AchievedConsistency: commit.AchievedConsistency,
		FallbackReason:      commit.FallbackReason,
		Namespace:           commit.Namespace,
		BackupType:          commit.BackupType,
		Strict:              strict,
		ChangeStreamSkipped: streamed.ChangeStreamSkipped,
	}
}

// totalSegments is the number of segments the backup holds, as the streamer
// counted them, or models.UnknownTotalSegments when the count failed or the
// streamer did not count.
func totalSegments(streamed *streamers.Stats) int64 {
	if !countSucceeded(streamed) {
		return models.UnknownTotalSegments
	}

	return streamed.SegmentsCounted
}

// foundNothing reports whether a run found nothing at all in the storage: no
// namespace, no manifest and no segment, and no commit record naming a
// namespace. That is what a backup id nothing was ever written under looks
// like, and it is the one thing a report cannot describe. A commit record
// naming a namespace the storage does not hold is a backup a restore refuses,
// which the report does describe.
func foundNothing(checked int64, streamed *streamers.Stats) bool {
	return checked == 0 &&
		streamed.Namespaces == 0 &&
		streamed.ManifestsFound == 0 &&
		streamed.ManifestsFailed == 0 &&
		len(streamed.EmptyNamespaces) == 0
}

// checkSegment reads a single segment and records what it found. A segment that
// fails becomes an issue rather than an error: one broken segment must not end
// the run.
func (v *SegValidator) checkSegment(ctx context.Context, seg *streamers.Segment, c *collector) {
	// Statistics are collected even when the segment breaks halfway: the
	// records read before the failure are real.
	stats, err := v.parseSegment(ctx, seg)

	c.addSegment(seg, stats, err)

	if err != nil {
		v.logger.DebugContext(ctx, "segment failed validation",
			slog.String("namespace", seg.Namespace),
			slog.String("segment", seg.Path),
			slog.Any("error", err),
		)
	}
}

// parseSegment downloads one segment and walks its records. Partial statistics
// are returned together with the error.
func (v *SegValidator) parseSegment(
	ctx context.Context, seg *streamers.Segment,
) (segment.Stats, error) {
	body, err := v.streamer.OpenSegment(ctx, seg)
	if err != nil {
		return segment.Stats{}, fmt.Errorf("failed to open segment: %w", err)
	}
	defer body.Close()

	buf, ok := v.bufPool.Get().(*bytes.Buffer)
	if !ok {
		buf = new(bytes.Buffer)
	}

	defer func() {
		buf.Reset()
		v.bufPool.Put(buf)
	}()

	// Read one byte past the limit, so an oversized segment is detected instead
	// of being silently truncated into a valid looking one.
	if _, err := buf.ReadFrom(io.LimitReader(body, segmentSizeLimit+1)); err != nil {
		return segment.Stats{}, fmt.Errorf("failed to read segment: %w", err)
	}

	if buf.Len() > segmentSizeLimit {
		return segment.Stats{}, fmt.Errorf("%w: over %d bytes", ErrSegmentTooLarge, segmentSizeLimit)
	}

	if err := checkAgainstManifest(seg, buf.Bytes()); err != nil {
		return segment.Stats{}, err
	}

	var opts []segment.Option
	if id, ok := seg.Partition(); ok {
		opts = append(opts, segment.WithPartition(id))
	}

	// The server refuses a segment whose frame names another stream than the
	// one whose manifest listed it.
	if blockType, ok := seg.Stream.BlockType(); ok {
		opts = append(opts, segment.WithBlockType(blockType))
	}

	stats, err := segment.Validate(buf.Bytes(), opts...)
	if err != nil {
		return stats, err
	}

	if seg.RecordCount != 0 && int64(stats.RecordCount) != seg.RecordCount {
		return stats, fmt.Errorf("%w: recorded %d, parsed %d",
			ErrRecordCountMismatch, seg.RecordCount, stats.RecordCount)
	}

	return stats, nil
}

// checkAgainstManifest compares a segment with what the manifest that named it
// records. A segment nothing recorded has only itself to be compared against,
// and is left to the parser.
//
// The checksum is what makes this worth doing: a record whose contents rotted
// still parses, because a parser walks sizes and markers rather than data, and
// only the checksum the backup wrote says the bytes came back as they went in.
func checkAgainstManifest(seg *streamers.Segment, payload []byte) error {
	if seg.Manifest == "" {
		return nil
	}

	if int64(len(payload)) != seg.Size {
		return fmt.Errorf("%w: recorded %d bytes, stored %d", ErrSizeMismatch, seg.Size, len(payload))
	}

	sum := fmt.Sprintf("%08x", crc32.Checksum(payload, castagnoliTable))
	if !strings.EqualFold(sum, seg.Checksum) {
		return fmt.Errorf("%w: recorded %s, stored %s", ErrChecksumMismatch, seg.Checksum, sum)
	}

	return nil
}

// collector gathers the outcome of every check. It is safe for concurrent use,
// and it keeps at most maxIssues issues of each kind, so a backup that is broken
// from end to end cannot exhaust memory through its own report.
type collector struct {
	mu             sync.Mutex
	issues         []models.ValidationIssue
	manifestIssues []models.ManifestIssue
	maxIssues      int

	unrecorded       []string
	checkedSegments  atomic.Int64
	invalidSegments  atomic.Int64
	recordedSegments atomic.Int64
	unrecordedCount  atomic.Int64
	missingSegments  atomic.Int64
	manifestProblems atomic.Int64
	records          atomic.Int64
	baseRecords      atomic.Int64
	incrRecords      atomic.Int64
	unclassified     atomic.Int64
	changeRecords    atomic.Int64
	unrecordedRecs   atomic.Int64
	parsedBytes      atomic.Int64
}

// newCollector creates a collector describing at most maxIssues failures of
// each kind.
func newCollector(maxIssues int) *collector {
	return &collector{maxIssues: maxIssues}
}

// addSegment records the outcome of checking one segment.
func (c *collector) addSegment(seg *streamers.Segment, stats segment.Stats, err error) {
	c.checkedSegments.Add(1)
	c.records.Add(int64(stats.RecordCount))

	c.addRecords(seg, int64(stats.RecordCount))

	c.parsedBytes.Add(int64(stats.ByteCount))

	if seg.Manifest != "" {
		c.recordedSegments.Add(1)
	}

	if seg.Unrecorded {
		c.unrecordedRecs.Add(int64(stats.RecordCount))
		c.addUnrecorded(seg)
	}

	if err == nil {
		return
	}

	c.invalidSegments.Add(1)

	// A segment a manifest named that the storage does not hold, or does not
	// hold whole, says something about the manifest rather than about the
	// segment, and is reported next to the manifest that named it.
	if seg.Manifest != "" && isManifestFailure(err) {
		if errors.Is(err, streamers.ErrSegmentMissing) {
			c.missingSegments.Add(1)
		}

		c.addManifestIssue(seg.Namespace, seg.Manifest, seg.Path, err)
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	if len(c.issues) < c.maxIssues {
		c.issues = append(c.issues, newIssue(seg, err))
	}
}

// addRecords counts the records read from one segment under the stream and the
// round that wrote them.
func (c *collector) addRecords(seg *streamers.Segment, records int64) {
	switch {
	case seg.Stream == streamers.ChangeStream:
		c.changeRecords.Add(records)
	case seg.Round == streamers.RoundBase:
		c.baseRecords.Add(records)
	case seg.Round == streamers.RoundIncremental:
		c.incrRecords.Add(records)
	default:
		c.unclassified.Add(records)
	}
}

// isManifestFailure reports whether a failure is one that says something about
// the manifest that named a segment rather than about the segment itself.
func isManifestFailure(err error) bool {
	return errors.Is(err, streamers.ErrSegmentMissing) ||
		errors.Is(err, ErrSizeMismatch) ||
		errors.Is(err, ErrChecksumMismatch) ||
		errors.Is(err, ErrRecordCountMismatch)
}

// addUnrecorded records one segment the storage holds that no manifest names,
// describing at most maxIssues of them and counting the rest.
func (c *collector) addUnrecorded(seg *streamers.Segment) {
	c.unrecordedCount.Add(1)

	c.mu.Lock()
	defer c.mu.Unlock()

	if len(c.unrecorded) < c.maxIssues {
		c.unrecorded = append(c.unrecorded, seg.Path)
	}
}

// addManifestIssue records one mismatch between a manifest and the storage.
// segmentPath is empty when the manifest itself could not be read.
func (c *collector) addManifestIssue(namespace, manifestPath, segmentPath string, err error) {
	c.manifestProblems.Add(1)

	c.mu.Lock()
	defer c.mu.Unlock()

	if len(c.manifestIssues) < c.maxIssues {
		c.manifestIssues = append(c.manifestIssues, models.ManifestIssue{
			Err:          err,
			Namespace:    namespace,
			ManifestPath: manifestPath,
			SegmentPath:  segmentPath,
		})
	}
}

// report turns what was collected, together with what the streamer saw on its
// way, into a report.
func (c *collector) report(backupID string, streamed *streamers.Stats) *models.ValidationReport {
	c.mu.Lock()
	defer c.mu.Unlock()

	checked := c.checkedSegments.Load()
	invalid := c.invalidSegments.Load()

	// A manifest the streamer could not read is a problem of the backup like
	// any other, and it is the streamer that met it.
	manifestIssues := c.manifestIssues

	for _, issue := range streamed.ManifestIssues {
		if len(manifestIssues) >= c.maxIssues {
			break
		}

		manifestIssues = append(manifestIssues, models.ManifestIssue{
			Err:          issue.Err,
			Namespace:    issue.Namespace,
			ManifestPath: issue.Path,
		})
	}

	return &models.ValidationReport{
		BackupID:        backupID,
		Issues:          c.issues,
		TotalSegments:   totalSegments(streamed),
		CheckedSegments: checked,
		ValidSegments:   checked - invalid,
		InvalidSegments: invalid,
		TotalRecords:    c.records.Load(),
		TotalBytes:      c.parsedBytes.Load(),

		BaseRoundRecords:        c.baseRecords.Load(),
		IncrementalRoundRecords: c.incrRecords.Load(),
		UnclassifiedRecords:     c.unclassified.Load(),
		ChangeStreamRecords:     c.changeRecords.Load(),

		Commit:          commitReport(streamed),
		EmptyNamespaces: streamed.EmptyNamespaces,
		Manifests: models.ManifestReport{
			Issues:          manifestIssues,
			Total:           streamed.ManifestsFound,
			Checked:         streamed.ManifestsRead,
			Superseded:      streamed.ManifestsSuperseded,
			CheckedSegments: c.recordedSegments.Load(),
			MissingSegments: c.missingSegments.Load(),
			Unrecorded:      c.unrecordedCount.Load(),

			UnrecordedRecords: c.unrecordedRecs.Load(),

			UnrecordedExamples: c.unrecorded,

			Problems: c.manifestProblems.Load() + streamed.ManifestsFailed,
		},
	}
}

// newIssue describes a failed segment, pointing at the offending record when
// the failure came from parsing one.
func newIssue(seg *streamers.Segment, err error) models.ValidationIssue {
	issue := models.ValidationIssue{
		Err:         err,
		Namespace:   seg.Namespace,
		SegmentPath: seg.Path,
		RecordIndex: models.UnknownRecordIndex,
	}

	if recErr, ok := errors.AsType[*segment.RecordError](err); ok {
		issue.RecordIndex = recErr.Index
		issue.Offset = recErr.Offset
	}

	return issue
}

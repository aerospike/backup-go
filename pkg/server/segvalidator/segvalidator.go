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
// they live in and hands them over either all of them or a random sample.
//
// A segment named by a manifest is checked against what the manifest records:
// one that the storage no longer holds, that is not the size it was written
// with, or whose bytes do not checksum to what was recorded, is a broken backup.
// The checksum covers every byte of the segment, so a segment that matches it
// reads back as it was written.
//
// Parsing every segment record by record, which WithParseSegments asks for,
// proves on top of that that a restore can consume them, and counts the records
// they hold against what the manifests record. It costs CPU and memory the
// checksum does not, so it is off by default. Without it, the records of the
// backup are counted from its manifests alone, and the segments no manifest
// names, which there is nothing to check against, are not downloaded.
//
// A backup is terabytes spread over billions of segments, so nothing here
// scales with their number. Segments are checked as the streamer names them,
// and nothing but the segment being parsed is held: a segment only checksummed
// is streamed through the checksum.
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
	"strconv"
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
	// different number of records than its manifest records, and reported for
	// a change stream manifest whose segments all parse, but hold together a
	// different number of records than it records.
	ErrRecordCountMismatch = fmt.Errorf("%w: record count does not match the manifest",
		errclass.ErrCorruptData)
)

// copyBufferSize is the size of the buffer a segment that is only checksummed
// is streamed through: large enough to take a segment in a few reads.
const copyBufferSize = 256 << 10

// castagnoliTable computes the CRC-32C the server checksums segments with.
var castagnoliTable = crc32.MakeTable(crc32.Castagnoli)

// Streamer names the segments of one backup and opens them. It is what a
// streamers.Streamer does, named here because this is where it is used.
type Streamer interface {
	// BackupID is the backup the streamer covers.
	BackupID() string
	// StreamAll sends every segment of the backup to out and closes it. What
	// it learns on its way is handed to handlers as it is learned, and it
	// stops on the first error a handler returns. It calls handlers.Started
	// once Stats reports the run it started, which is what Progress waits
	// for before it takes anything from Stats, and hands handlers.Finished
	// what Stats reports of the run once it is over, which the report and
	// Progress take from then on, as another run may clear Stats.
	StreamAll(ctx context.Context, out chan<- streamers.Segment, handlers streamers.Handlers) error
	// StreamSample sends n segments picked at random to out and closes it,
	// handing what it learns to handlers as StreamAll does. When recordedOnly
	// is set, it picks only segments a manifest records.
	StreamSample(ctx context.Context, n int, recordedOnly bool, out chan<- streamers.Segment,
		handlers streamers.Handlers) error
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

	// bufPool recycles the buffers a parsed segment is read into. A buffer is
	// sized to the segment its manifest records, and segments are bounded by
	// segmentSizeLimit, so the pool holds at most parallel buffers of about
	// that size.
	bufPool sync.Pool
	// copyPool recycles the buffers a segment that is only checksummed is
	// streamed through.
	copyPool sync.Pool

	// parallel bounds the number of segments checked at once.
	parallel int
	// issues is where every issue a run finds is written.
	issues io.Writer
	// parseSegments tells to parse every segment checked, see
	// WithParseSegments.
	parseSegments bool

	// current is the run going on, or the last one, which Progress reports
	// on, and running tells that a run goes on, which is one at a time.
	current atomic.Pointer[runProgress]
	running atomic.Bool
}

// runProgress is what Progress needs of a run.
type runProgress struct {
	collector  *collector
	sampleSize int
	// started is set once the streamer started the run: before that, what
	// it reports is what another run left. streamed is set once the streamer
	// returned, and over once Validate returns, which is what lets Progress
	// report 100.
	started  atomic.Bool
	streamed atomic.Bool
	over     atomic.Bool
	// finished is what the streamer reported of the run once it was over.
	finished atomic.Pointer[streamers.Stats]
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

// WithParseSegments sets whether the segments checked are parsed record by
// record. By default they are not: a segment is downloaded and checked against
// the size and the checksum its manifest records, and nothing else.
//
// Parsing proves that a restore can consume a segment, that every record of a
// query stream segment belongs to the partition it is restored into, and that
// a segment holds the number of records its manifest records, or, for the
// change stream, that the segments of a manifest hold together the number it
// records. The records read are counted in the report next to the count of
// the manifests. It also checks the segments no manifest names, which can only
// be checked by parsing them.
func WithParseSegments(parse bool) Option {
	return func(v *SegValidator) {
		v.parseSegments = parse
	}
}

// NewSegValidator creates a validator reading its segments from streamer, which
// covers the one backup the validator checks, and writing every issue it finds
// to issues, one models.Issue per line as JSON, as it finds it. A run that finds
// nothing wrong writes nothing. issues is written to from one run at a time,
// one Write per issue, and is not closed. By default the validator checks as
// many segments at once as the machine has CPUs, does not parse them and logs
// nothing.
func NewSegValidator(streamer Streamer, issues io.Writer, opts ...Option) (*SegValidator, error) {
	if streamer == nil {
		return nil, fmt.Errorf("%w: streamer must not be nil", errclass.ErrInvalidConfig)
	}

	if issues == nil {
		return nil, fmt.Errorf("%w: issues writer must not be nil", errclass.ErrInvalidConfig)
	}

	v := &SegValidator{
		streamer: streamer,
		// nil-safe default, so a missing logger never panics.
		logger:   slog.New(slog.DiscardHandler),
		parallel: max(runtime.NumCPU(), 1),
		issues:   issues,
		bufPool: sync.Pool{
			New: func() any { return new(bytes.Buffer) },
		},
		copyPool: sync.Pool{
			New: func() any {
				buf := make([]byte, copyBufferSize)

				return &buf
			},
		},
	}

	for _, opt := range opts {
		opt(v)
	}

	return v, nil
}

// Validate checks the backup the streamer covers.
//
// If sampleSize is CheckAll, every segment of the backup is checked. Otherwise
// the streamer picks sampleSize segments at random and only those are
// downloaded, which is what keeps a spot check of a backup of any size from
// downloading more than its sample. Either way the streamer reads every
// manifest a restore reads, to count the records of the backup, and counts the
// segments the backup holds by listing the data directories of the streams a
// restore reads alongside the check, so the report tells how big the backup is
// next to how much of it was checked. Reading the manifests and listing the
// data directories are the parts of a sampled run that grow with the backup,
// and a sampled run checks its segments once the manifests are read. A check
// over before the count waits for it and logs that it does. A count the
// storage refuses does not fail the run: the report then gives the total as
// models.UnknownTotalSegments.
//
// Progress follows the run while it goes on. A SegValidator runs one Validate
// at a time: the streamer counts for one run, and a run that starts clears
// what the one before it counted. A Validate called while another goes on
// fails with streamers.ErrRunning and leaves the one going on alone.
//
// Anything wrong with the backup a restore trips over is written to the issues
// writer as it is found and counted in the report, rather than aborting the
// run; only a canceled context, a storage that fails to serve the backup once
// the streamer retried it (see streamers.WithRetryPolicy), and an issues writer
// that fails stop it early: a backup that cannot be read is not passed for a
// broken one. Issues found before a run stops early are written all the same,
// and a read the stopping run broke off is no issue. A commit record a restore
// refuses to start from is written as soon as it is read, before any segment
// is checked.
func (v *SegValidator) Validate(
	ctx context.Context, sampleSize int,
) (*models.ValidationReport, error) {
	if !v.running.CompareAndSwap(false, true) {
		return nil, streamers.ErrRunning
	}
	defer v.running.Store(false)

	c := newCollector(newIssueWriter(v.issues))

	// The segments of a change stream manifest add up to what it records only
	// when all of them are checked.
	if v.parseSegments && sampleSize <= CheckAll {
		c.changeManifests = make(map[string]*changeManifestCount)
	}

	run := &runProgress{collector: c, sampleSize: sampleSize}
	v.current.Store(run)

	defer run.over.Store(true)

	if err := v.runChecks(ctx, run); err != nil {
		return nil, err
	}

	return v.finishReport(ctx, run)
}

// runChecks streams the segments of run to a pool of checkers and waits for
// both the streamer and the checkers to be done.
func (v *SegValidator) runChecks(ctx context.Context, run *runProgress) error {
	c := run.collector

	handlers := streamers.Handlers{
		Started: func() { run.started.Store(true) },
		Finished: func(stats *streamers.Stats) {
			final := *stats
			run.finished.Store(&final)
		},
		Issue:          c.addStreamerIssue,
		Commit:         c.addCommit,
		ChangeManifest: c.addChangeManifest,
	}

	// The streamer fills a channel a pool of workers drains, so a slow check
	// throttles the streaming instead of letting segments pile up in memory.
	segments := make(chan streamers.Segment, v.parallel)

	g, gctx := errgroup.WithContext(ctx)

	g.Go(func() error {
		defer run.streamed.Store(true)

		if run.sampleSize <= CheckAll {
			return v.streamer.StreamAll(gctx, segments, handlers)
		}

		// Without parsing, a segment no manifest records is skipped, so the
		// sample is drawn from the segments the manifests record alone.
		return v.streamer.StreamSample(gctx, run.sampleSize, !v.parseSegments, segments, handlers)
	})

	// The checkers are waited for apart from the streamer, so that a run whose
	// segments are all checked can tell it waits for the count.
	var checkers sync.WaitGroup

	for range v.parallel {
		checkers.Add(1)

		g.Go(func() error {
			defer checkers.Done()

			return v.checkAll(gctx, segments, c)
		})
	}

	checkers.Wait()
	v.logPendingCount(gctx, run)

	if err := g.Wait(); err != nil {
		// A read the caller stopping the run broke off may fail as the
		// storage failing, which it is not.
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}

		return err
	}

	return nil
}

// checkAll checks every segment received from segments until the channel is
// closed or the run stops.
func (v *SegValidator) checkAll(ctx context.Context, segments <-chan streamers.Segment, c *collector) error {
	for seg := range segments {
		if err := v.checkSegment(ctx, &seg, c); err != nil {
			return err
		}

		if err := ctx.Err(); err != nil {
			return err
		}
	}

	return nil
}

// finishReport builds the report of a run whose streamer and checkers are
// done.
func (v *SegValidator) finishReport(ctx context.Context, run *runProgress) (*models.ValidationReport, error) {
	c := run.collector
	streamed := run.stats(v.streamer)

	// A run counting no segment is not a failure by itself: a namespace that
	// held no records is backed up into manifests recording nothing, and such a
	// backup reads back as well as any other. Only a run that came back having
	// found nothing whatsoever has nothing to report on.
	if foundNothing(c.handledSegments(), &streamed) {
		return nil, fmt.Errorf("%w: %s", ErrNoSegments, v.streamer.BackupID())
	}

	if err := c.checkChangeManifests(); err != nil {
		return nil, err
	}

	report := c.report(v.streamer.BackupID(), &streamed)
	report.SegmentsParsed = v.parseSegments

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
// what it is for, and returns zero values before the first run starts. It
// takes nothing from the streamer before the streamer started the run, so it
// never tells what another run counted, whether the run before it or one
// another SegValidator sharing the streamer runs.
func (v *SegValidator) Progress() models.ValidationProgress {
	r := v.current.Load()
	if r == nil {
		return models.ValidationProgress{}
	}

	// Whether the run is over is read before what it reports, so a run seen
	// over is seen whole.
	over := r.over.Load()

	var streamed streamers.Stats
	if r.started.Load() {
		streamed = r.stats(v.streamer)
	}

	c := r.collector

	return progressOf(c.checkedSegments.Load(), c.skippedSegments.Load(), r.sampleSize, over, &streamed)
}

// stats is what the streamer reports of the run. A streamer that returned
// without counting never will, so its count is taken as over and not done.
func (r *runProgress) stats(streamer Streamer) streamers.Stats {
	// Whether the streamer returned is read before what it reports, so a
	// count it finished on its way out is seen whole.
	returned := r.streamed.Load()

	// Once the run is over, what the streamer reports may be another run.
	var streamed streamers.Stats
	if final := r.finished.Load(); final != nil {
		streamed = *final
	} else {
		streamed = streamer.Stats()
	}

	if returned && !streamed.CountDone {
		streamed.CountDone = true
		streamed.CountErr = streamers.ErrNotCounted
	}

	return streamed
}

// progressOf works out the progress of a run that checked checked segments and
// skipped skipped of them, asked for sampleSize of them, from what the streamer
// reports. A segment skipped is one the run is done with, as a checked one is.
// over tells that the run is over.
func progressOf(
	checked, skipped int64, sampleSize int, over bool, streamed *streamers.Stats,
) models.ValidationProgress {
	p := models.ValidationProgress{
		CheckedSegments:    checked,
		SkippedSegments:    skipped,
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
		p.CheckedPct = percent(checked+skipped, p.SegmentsToCheck)
	case streamed.Named:
		// A run naming no segment has none to check.
		p.CheckedPct = maxPct
	}

	p.CountedPct = countedPct(streamed)
	p.Pct = min(p.CheckedPct, p.CountedPct)

	// Every segment checked and every directory counted is not the end of a
	// run: a sampled one still reads the manifests of the whole backup, a full
	// one still compares the records of the change stream manifests, and the
	// segments to check may be an estimate that is short of them.
	if !over {
		p.Pct = min(p.Pct, maxPctBeforeOver)
	}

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
	// maxPctBeforeOver is the highest progress of a run that is not over.
	maxPctBeforeOver = maxPct - 1.0/pctPrecision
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
// naming a namespace the storage does not hold is a backup a restore takes for
// an empty one, which the report does describe.
func foundNothing(checked int64, streamed *streamers.Stats) bool {
	return checked == 0 &&
		streamed.Namespaces == 0 &&
		streamed.ManifestsFound == 0 &&
		streamed.ManifestIssues == 0 &&
		len(streamed.EmptyNamespaces) == 0
}

// checkSegment reads a single segment and records what it found. A segment that
// fails becomes an issue rather than an error: one broken segment must not end
// the run. The error returned is that of writing the issue out, or the one that
// ends the run, see stopErr.
func (v *SegValidator) checkSegment(ctx context.Context, seg *streamers.Segment, c *collector) error {
	if !v.parseSegments {
		// A segment no manifest names has nothing to be checked against but
		// its own records.
		if seg.Manifest == "" {
			c.addSkipped(seg)

			return nil
		}

		err := v.verifySegment(ctx, seg)
		if stop := stopErr(ctx, seg, err); stop != nil {
			return stop
		}

		v.logFailure(ctx, seg, err)

		return c.addSegment(seg, segment.Stats{}, err)
	}

	// Statistics are collected even when the segment breaks halfway: the
	// records read before the failure are real.
	stats, err := v.parseSegment(ctx, seg)
	if stop := stopErr(ctx, seg, err); stop != nil {
		return stop
	}

	c.addChangeRecords(seg, int64(stats.RecordCount), err)
	v.logFailure(ctx, seg, err)

	return c.addSegment(seg, stats, err)
}

// stopErr is the error that ends the run when reading seg failed with err, nil
// when err is an issue of the segment. A read the run stopped says nothing about
// the segment. Neither does a storage that failed to serve it once the streamer
// retried it: the backup cannot be read, which ends the run rather than being
// passed for a broken segment.
func stopErr(ctx context.Context, seg *streamers.Segment, err error) error {
	switch {
	case err == nil:
		return nil
	case ctx.Err() != nil:
		return ctx.Err()
	case errors.Is(err, errclass.ErrStorage):
		return fmt.Errorf("failed to check segment %s: %w", seg.Path, err)
	default:
		return nil
	}
}

// logFailure logs a segment that failed validation.
func (v *SegValidator) logFailure(ctx context.Context, seg *streamers.Segment, err error) {
	if err == nil {
		return
	}

	v.logger.DebugContext(ctx, "segment failed validation",
		slog.String("namespace", seg.Namespace),
		slog.String("segment", seg.Path),
		slog.Any("error", err),
	)
}

// verifySegment downloads one segment a manifest names and checks it against
// the size and the checksum the manifest records, without parsing it. The
// segment is streamed through the checksum rather than held.
func (v *SegValidator) verifySegment(ctx context.Context, seg *streamers.Segment) error {
	body, err := v.streamer.OpenSegment(ctx, seg)
	if err != nil {
		return fmt.Errorf("failed to open segment: %w", err)
	}
	defer body.Close()

	hash := crc32.New(castagnoliTable)

	buf, ok := v.copyPool.Get().(*[]byte)
	if !ok {
		b := make([]byte, copyBufferSize)
		buf = &b
	}
	defer v.copyPool.Put(buf)

	// Read one byte past the limit, so an oversized segment is detected rather
	// than read on without end.
	size, err := io.CopyBuffer(hash, io.LimitReader(body, segmentSizeLimit+1), *buf)
	if err != nil {
		return fmt.Errorf("failed to read segment: %w", err)
	}

	if size > segmentSizeLimit {
		return fmt.Errorf("%w: over %d bytes", ErrSegmentTooLarge, segmentSizeLimit)
	}

	return compareWithManifest(seg, size, hash.Sum32())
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

	// A buffer grown as it is read ends up twice the size of the segment, so
	// it is sized to the segment its manifest records first, with the room
	// reading to its end takes.
	if seg.Manifest != "" && seg.Size > 0 && seg.Size <= segmentSizeLimit {
		buf.Grow(int(seg.Size) + bytes.MinRead)
	}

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

	return compareWithManifest(seg, int64(len(payload)), crc32.Checksum(payload, castagnoliTable))
}

// compareWithManifest compares the size and the CRC-32C of a stored segment
// with what its manifest records.
func compareWithManifest(seg *streamers.Segment, size int64, checksum uint32) error {
	if size != seg.Size {
		return fmt.Errorf("%w: recorded %d bytes, stored %d", ErrSizeMismatch, seg.Size, size)
	}

	if recorded, ok := parseChecksum(seg.Checksum); !ok || recorded != checksum {
		return fmt.Errorf("%w: recorded %s, stored %08x", ErrChecksumMismatch, seg.Checksum, checksum)
	}

	return nil
}

// checksumDigits is the number of hexadecimal digits a manifest writes a
// CRC-32C in.
const checksumDigits = 8

// parseChecksum reads a CRC-32C as a manifest records it: eight hexadecimal
// digits, in either case. ok is false for anything else, which matches no
// checksum.
func parseChecksum(recorded string) (sum uint32, ok bool) {
	if len(recorded) != checksumDigits {
		return 0, false
	}

	parsed, err := strconv.ParseUint(recorded, 16, 32)
	if err != nil {
		return 0, false
	}

	return uint32(parsed), true
}

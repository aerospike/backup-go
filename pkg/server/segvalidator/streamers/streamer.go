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

// Package streamers names the segments of one Aerospike server side backup and
// opens them, so that a validator can prove the backup reads back.
//
// A Streamer covers a single backup, the one it was created for, and offers the
// two ways of going through it a dry run needs: every segment it holds, or a
// number of segments picked at random. Both are built on the fixed layout of a
// backup, described in layout.go.
//
// A backup is terabytes spread over billions of segments, and nothing here
// scales with that number. Directories are listed, never downloaded, a listing
// is consumed page by page instead of being collected, and a sample is drawn
// from the manifests of a stream, which name a partition worth of segments per
// download, rather than from the segments themselves. The only thing this
// package ever transfers is the commit record, the manifests, which every run
// reads to count the records of the backup, and the segments a caller asks it
// to open.
package streamers

import (
	"cmp"
	"context"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"path"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/aerospike/backup-go/models"
	"github.com/aerospike/backup-go/pkg/server/segvalidator/segment"
	"golang.org/x/sync/errgroup"
)

const (
	// defaultConcurrency is tuned for listings and downloads waiting on a
	// network rather than on a CPU.
	defaultConcurrency = 16
	// defaultScanLimit bounds the files one listing of a data directory looks
	// at while sampling a stream whose manifests record no segment. A sample is
	// drawn from the files scanned, so this is what keeps sampling a bounded
	// amount of work on a directory of any size.
	defaultScanLimit = 100_000
	// maxLooseSegments is the number of segments a data directory may hold
	// outside of its partitions before it is walked as one directory instead.
	maxLooseSegments = 4096
	// maxSegmentRecords bounds the records a segment can hold: every record
	// takes at least a byte of the largest segment the server restores.
	maxSegmentRecords = segment.MaxSegmentSize
)

// Segment locates one segment of a backup and says how big it is meant to be.
type Segment struct {
	// Namespace is the Aerospike namespace the segment belongs to.
	Namespace string
	// Stream is the stream the segment was written by.
	Stream Stream
	// Round is the round of the query stream the segment was written by, or
	// RoundUnknown when it cannot be told.
	Round Round
	// Path locates the segment from the root of the storage.
	Path string
	// Manifest locates the manifest that named this segment, and is empty for a
	// segment found by listing a data directory. A segment that has one has a
	// recorded Size, Checksum and RecordCount worth comparing against what the
	// storage returns.
	Manifest string
	// Checksum is the CRC-32C a manifest records for the whole segment object,
	// as the eight hexadecimal digits it is written in. A manifest records one
	// for every segment it names, so it is meaningless only for a segment no
	// manifest named, which leaves it empty.
	Checksum string
	// RecordCount is the number of records a manifest records for the segment.
	// It is zero for a segment no manifest named and for one its manifest
	// records no count for, as a change stream manifest does not. A segment
	// always holds a record, so zero is never a count a manifest could mean.
	RecordCount int64
	// Unrecorded marks a segment the storage holds that no manifest names. It
	// is read like any other, but nothing recorded what it should be, and it is
	// either the leftover of an interrupted flush or the sign of a manifest
	// that never made it.
	Unrecorded bool
	// Size is the size a manifest records for the segment, or the size the
	// storage reported when listing it.
	Size int64
}

// Partition returns the partition a query stream segment is restored into, and
// so the partition every record of it must belong to.
//
// The server restores a partition from the segments its manifests name, and
// takes the partition from the manifest name, not from where the segment
// sits. A segment found by listing has no manifest, and its partition is the
// directory the server wrote it into, data/p<id>/.
//
// ok is false for a change stream segment, which mixes partitions, and for a
// segment whose manifest or, lacking one, directory assigns no partition.
func (s *Segment) Partition() (id int, ok bool) {
	if s.Stream != QueryStream {
		return 0, false
	}

	if s.Manifest != "" {
		return partitionOfManifest(s.Manifest)
	}

	return partitionOfDir(s.Path)
}

// ManifestRecords is the number of records the manifests a restore reads
// record, by the stream and the round that wrote them. Nothing is downloaded but
// the manifests to count them.
type ManifestRecords struct {
	// BaseRound is the number of records of the base round of the query
	// stream: the record_count of the segments of that round.
	BaseRound int64
	// IncrementalRound is the number of records of the incremental round of
	// the query stream: the record_count of the segments of that round.
	IncrementalRound int64
	// Unclassified is the number of records of the query stream segments whose
	// round cannot be told, see RoundUnknown.
	Unclassified int64
	// ChangeStream is the number of records of the change stream: the
	// num_records of the manifest of every node a restore reads.
	ChangeStream int64
}

// Total is the sum of the records of both streams.
func (r ManifestRecords) Total() int64 {
	return r.BaseRound + r.IncrementalRound + r.Unclassified + r.ChangeStream
}

// Stats is what a run learned about the backup on its way. Every run lists and
// reads every manifest a restore reads, a sampled run to count their records,
// so what is learned of the manifests describes the whole backup either way:
// ManifestsFound, ManifestsRead, ManifestIssues, ManifestsSuperseded,
// EmptyNamespaces and ManifestRecords. Segments and Named describe the segments
// the run named, which for a sampled run is the sample.
type Stats struct {
	// Namespaces is the number of namespaces the backup holds.
	Namespaces int64
	// ManifestsFound is the number of manifests the run listed.
	ManifestsFound int64
	// ManifestsRead is the number of manifests the run read whole.
	ManifestsRead int64
	// ManifestIssues is the number of manifest issues the run met, each of
	// which was handed to Handlers.Issue when one is set and no handler
	// failed before it. Most are about one manifest, some about a stream as a
	// whole, such as a namespace without query stream manifests or a change
	// stream of more nodes than the server restores.
	ManifestIssues int64
	// Segments is the number of segments the run named to its caller.
	Segments int64
	// Named tells that the run named every segment it is going to name, so
	// Segments is final. A run that failed before it named them all never
	// sets it; one that failed after it did keeps it set.
	Named bool
	// SegmentsCounted is the number of segments the data directories of the
	// streams a restore reads hold, counted so far. Every run counts them
	// alongside naming its segments, by listing the directories, so the count
	// is final once CountDone is set and CountErr is nil.
	SegmentsCounted int64
	// SegmentsEstimate is what SegmentsCounted is estimated to end on, from
	// the directories counted so far, and SegmentsCounted itself once the
	// count is done. A count that failed is estimated from what it got
	// through.
	SegmentsEstimate int64
	// DirectoriesToCount is the number of directories the count lists, known
	// once the shape of the backup is.
	DirectoriesToCount int64
	// DirectoriesCounted is the number of them listed so far.
	DirectoriesCounted int64
	// CountDone tells that the count is over, successfully or not.
	CountDone bool
	// CountErr is why the count failed, which leaves SegmentsCounted short of
	// what the backup holds. It does not fail the run: the segments the run
	// named are named and checked all the same.
	CountErr error
	// ManifestsSuperseded is the number of change stream manifests the run
	// listed and did not read, because a newer manifest of the same node
	// replaced them and a restore reads that one alone.
	ManifestsSuperseded int64
	// Commit is what the commit record of the backup says. It decides whether
	// a restore starts at all, and whether the change stream is part of it.
	Commit CommitRecord
	// EmptyNamespaces are the namespaces a restore finds no query stream
	// manifest for, sorted. A sampled run tells them too, once it has listed
	// every manifest.
	EmptyNamespaces []string
	// ChangeStreamSkipped tells that the change stream was not read, because
	// the backup is fuzzy and a restore never reads it.
	ChangeStreamSkipped bool
	// ManifestRecords is the number of records the manifests a restore reads
	// record, counted so far. Both ways of streaming read every such manifest
	// to count them, a sampled run included, so it is the total of the backup
	// once the run is over.
	ManifestRecords ManifestRecords
	// ManifestRecordsPartial tells that ManifestRecords is short of the
	// records the backup holds: a manifest a restore reads is broken, records
	// no count, or one no segment can hold, or the segments of a stream are
	// found in its data directories while no manifest records any of them. A
	// storage failing to serve the manifests fails the run instead.
	ManifestRecordsPartial bool
}

// Streamer streams the segments of one backup out of the storage holding it.
// One backup is validated at a time, so the backup is fixed when the streamer
// is created and every path it produces belongs to it.
type Streamer struct {
	// store is what the run lists and downloads manifests through. Its
	// requests share one limit of concurrency, see WithConcurrency.
	store store
	// segments is what OpenSegment downloads segments through. It is not
	// limited, so the number of segments checked at once is the caller's.
	segments store
	logger   *slog.Logger
	// backupID names the directory of the backup.
	backupID string
	// prefix is the path the backup was written under, empty for a backup at
	// the root of the storage.
	prefix string
	// dir locates the directory of the backup, prefix and backupID joined.
	dir     string
	stats   stats
	options Options
	// sink passes what the run going on learns to its handlers. It is set as
	// a run starts, before any goroutine of the run does, and cleared once
	// every goroutine of the run is over. running tells that a run goes on,
	// which is one at a time.
	sink    *runSink
	running atomic.Bool
}

// Options are the settings of a Streamer.
type Options struct {
	// concurrency bounds the listings and manifest downloads running at once.
	// The requests a run sends to the storage share it, whatever part of the
	// run sends them.
	concurrency int
	// scanLimit bounds the files one listing of a data directory looks at
	// while sampling a stream whose manifests record no segment.
	scanLimit int
	// seed is what the sampling draws its randomness from.
	seed uint64
	// retryPolicy is what a download the storage breaks off is retried by.
	retryPolicy *models.RetryPolicy
}

// Option configures a Streamer.
type Option func(*Streamer)

// WithLogger sets the logger. A nil logger is ignored.
func WithLogger(logger *slog.Logger) Option {
	return func(s *Streamer) {
		if logger != nil {
			s.logger = logger
		}
	}
}

// WithPath sets the path the backup was written under, relative to the root of
// the storage: the prefix of its keys in a bucket, or a directory below the root
// directory of a local storage. Surrounding slashes are ignored. By default the
// backup sits at the root of the storage.
func WithPath(prefix string) Option {
	return func(s *Streamer) {
		s.prefix = prefix
	}
}

// WithConcurrency sets the number of listings and manifest downloads running at
// once. It bounds the requests a run starts against the storage, a page of a
// listing and the read of a directory being one each: naming the segments and
// counting the segments the backup holds run at the same time and share the
// limit. A manifest is read once its download started, outside of it, and
// segment downloads, which OpenSegment serves, are not part of it. Values
// below one are ignored.
func WithConcurrency(n int) Option {
	return func(s *Streamer) {
		if n > 0 {
			s.options.concurrency = n
		}
	}
}

// WithScanLimit sets how many files a single listing of a data directory looks
// at when a sampled run samples a stream whose manifests record no segment
// from its data. Such a sample is drawn from the files scanned, so a higher
// limit spreads it wider and costs more listing requests. It bounds nothing
// else: the sample of a stream whose manifests record segments is drawn from
// every manifest, and the count of the segments lists every data directory in
// full. Values below one are ignored.
func WithScanLimit(n int) Option {
	return func(s *Streamer) {
		if n > 0 {
			s.options.scanLimit = n
		}
	}
}

// WithRetryPolicy sets how a download of a segment or a manifest from an object
// storage the storage breaks off is retried: resumed from where it broke off,
// as the readers of io/storage do. The request starting a download is retried
// by the client the streamer was created with. A download that still fails is
// an errclass.ErrStorage, which stops a run: the backup cannot be read. By
// default models.NewDefaultRetryPolicy is used; nil retries nothing.
func WithRetryPolicy(policy *models.RetryPolicy) Option {
	return func(s *Streamer) {
		s.options.retryPolicy = policy
	}
}

// WithSeed fixes what the sampling draws its randomness from, which makes a
// sampled run repeatable. By default every run picks its own seed.
func WithSeed(seed uint64) Option {
	return func(s *Streamer) {
		s.options.seed = seed
	}
}

// newStreamer creates a streamer over one backup of a storage.
func newStreamer(st store, backupID string, opts ...Option) (*Streamer, error) {
	if err := checkBackupID(backupID); err != nil {
		return nil, err
	}

	s := &Streamer{
		segments: st,
		backupID: backupID,
		// nil-safe default, so a missing logger never panics.
		logger: slog.New(slog.DiscardHandler),
		options: Options{
			concurrency: defaultConcurrency,
			scanLimit:   defaultScanLimit,
			retryPolicy: models.NewDefaultRetryPolicy(),
			//nolint:gosec // Sampling does not need a cryptographic source.
			seed: rand.Uint64(),
		},
	}

	for _, opt := range opts {
		opt(s)
	}

	if err := s.options.retryPolicy.Validate(); err != nil {
		return nil, err
	}

	// A storage that cannot retry its downloads is one where nothing breaks
	// them off, such as a local directory.
	if rs, ok := st.(retrier); ok {
		st = rs.withRetry(s.options.retryPolicy, s.logger)
		s.segments = st
	}

	// Every request but a segment download shares one limit, so the listings
	// counting the backup and the ones naming its segments do not add up to
	// more than the concurrency asked for. A storage that cannot share one
	// is used as it is, so a store wrapping another one shares the limit only
	// if it forwards limited.
	s.store = st
	if ls, ok := st.(limitable); ok {
		s.store = ls.limited(newLimiter(s.options.concurrency))
	}

	prefix, err := cleanPrefix(s.prefix)
	if err != nil {
		return nil, err
	}

	s.prefix = prefix
	s.dir = path.Join(prefix, backupID)

	return s, nil
}

// BackupID is the backup this streamer covers.
func (s *Streamer) BackupID() string {
	return s.backupID
}

// Stats reports what the run learned about the backup. It is safe to call while
// a run is going on, which is how its progress is followed: the counts are then
// what the run got to so far.
func (s *Streamer) Stats() Stats {
	return s.stats.snapshot()
}

// OpenSegment downloads the payload of one segment, and returns
// ErrSegmentMissing when the storage does not hold it, which is what a manifest
// naming a segment that is gone looks like. The caller closes the reader.
func (s *Streamer) OpenSegment(ctx context.Context, seg *Segment) (io.ReadCloser, error) {
	return s.segments.open(ctx, seg.Path)
}

// StreamAll sends every segment of the backup to out and closes it before
// returning. Segments arrive in an unspecified order.
//
// They come from the manifests, which is what makes a full run worth more than
// reading whatever the storage happens to hold: a manifest says how big a
// segment was written and what it checksummed to, and it names the segments a
// restore will look for, so a segment that went missing is missing from the
// listing but not from the manifest that promised it.
//
// A stream whose manifests are missing or unreadable falls back to the segments
// its data directories list, so that a backup missing its metadata is still
// read rather than silently skipped.
//
// The commit record of the backup is read first and reported in Stats. The
// change stream of a backup it says is fuzzy is skipped, as a restore skips it,
// and the change stream of a node is read from its newest manifest alone.
//
// The segments the backup holds are counted alongside, see count.go: out is
// closed as soon as every segment is sent, and StreamAll returns once the count
// is done too, reporting it in Stats.SegmentsCounted.
//
// Nothing but the commit record and the manifests is downloaded here, and a
// manifest is walked as it arrives. The work of one stream runs in parallel and
// a slow consumer throttles it, so a backup of any size is walked at the speed
// it is checked and never piles up in memory.
//
// What the run learns on its way is handed to handlers as it is learned: every
// manifest issue, counted in Stats.ManifestIssues, the commit record, and every
// change stream manifest read whole. The run stops on the first error a
// handler returns, and returns it.
//
// A streamer serves one run at a time; a run started while another goes on
// fails with ErrRunning and closes out.
func (s *Streamer) StreamAll(ctx context.Context, out chan<- Segment, handlers Handlers) error {
	runCtx, end, err := s.startRun(ctx, handlers)
	if err != nil {
		close(out)

		return err
	}
	defer end()

	return s.runErr(ctx, s.streamAll(runCtx, out))
}

// streamAll is StreamAll once the run is started.
func (s *Streamer) streamAll(ctx context.Context, out chan<- Segment) error {
	closeOut := sync.OnceFunc(func() { close(out) })
	defer closeOut()

	// A run that ends before counting leaves the count over, and failed.
	defer s.stats.countDone.Store(true)

	units, namespaces, err := s.restoredUnits(ctx)
	if err != nil {
		s.stats.countFailed(err)

		return err
	}

	counts := newUnitCounts(units, true)

	// Every unit lets go of what the count kept of it once the run is over,
	// including the ones a failed run never named.
	defer func() {
		for _, uc := range counts {
			uc.release()
		}
	}()

	return s.nameAndCount(ctx, units, counts, false, closeOut, func(ctx context.Context) error {
		// The units are walked one after the other, each of them using the
		// whole concurrency, because whether a unit falls back to its data
		// directories is only known once its manifests have been read.
		for i := range units {
			if err := s.streamUnit(ctx, &units[i], counts[i], out); err != nil {
				return err
			}
		}

		s.checkEmptyNamespaces(namespaces)

		return nil
	})
}

// checkEmptyNamespaces reports the namespaces of the backup a restore finds no
// query stream manifest for: the ones the storage holds, and the one the commit
// record names, which may be missing from the storage altogether.
//
// The server restores a namespace without a single manifest as an empty backup
// when the coordinates are proven: the commit record is complete and names that
// namespace, as it does for a full backup of an empty namespace. It also
// restores an incremental backup that captured nothing as part of a backup-ids
// list. Restoring any other backup, a namespace without a single manifest whose
// name it reads fails the restore, which is a problem of the backup. Of an
// incremental backup, or of the namespace a complete commit record names, it is
// only reported, because a restore takes it.
func (s *Streamer) checkEmptyNamespaces(namespaces []string) {
	commit := s.stats.commitRecord()

	candidates := namespaces
	if commit.Namespace != "" && !slices.Contains(namespaces, commit.Namespace) {
		candidates = append(slices.Clone(namespaces), commit.Namespace)
	}

	var empty []string

	for _, namespace := range candidates {
		if s.stats.queryManifests(namespace) == 0 {
			empty = append(empty, namespace)
		}
	}

	slices.Sort(empty)
	s.stats.setEmptyNamespaces(empty)

	if commit.BackupType == BackupTypeIncremental {
		return
	}

	for _, namespace := range empty {
		if commit.provesEmpty(namespace) {
			continue
		}

		s.reportIssue(QueryStream, namespace, s.queryManifestDir(namespace),
			fmt.Errorf("%w: %s", ErrNoQueryManifests, namespace))
	}
}

// queryManifestDir locates the directory a restore lists the query stream
// manifests of a namespace in.
func (s *Streamer) queryManifestDir(namespace string) string {
	return path.Join(streamRoot(s.dir, namespace, QueryStream), manifestDir)
}

// countQueryManifest counts a query stream manifest a restore reads, which is
// one in the manifest directory of the stream whose name the server reads, and
// reports a partition the first time it has more of them than the server
// restores, which fails the restore.
func (s *Streamer) countQueryManifest(u *unit, m file) {
	if !strings.HasPrefix(m.Path, s.queryManifestDir(u.namespace)+"/") {
		return
	}

	partition, ok := partitionOfManifest(m.Path)
	if !ok {
		return
	}

	if n := s.stats.addQueryManifest(u.namespace, partition); n == maxManifestsPerPartition+1 {
		s.reportIssue(u.stream, u.namespace, m.Path,
			fmt.Errorf("%w: partition %d has more than %d manifests, the server restores at most %d",
				ErrManifestUnusable, partition, maxManifestsPerPartition, maxManifestsPerPartition))
	}
}

// streamUnit sends every segment of one stream of one namespace: the ones its
// manifests record, and then the ones the storage holds that they do not.
func (s *Streamer) streamUnit(ctx context.Context, u *unit, uc *unitCount, out chan<- Segment) error {
	// What the count kept of the unit is not needed once it is named,
	// whichever way that went.
	defer uc.release()

	rec := newRecorded()

	recorded, err := s.streamManifests(ctx, u, rec, out)
	if err != nil {
		return err
	}

	if recorded > 0 {
		return s.streamUnrecorded(ctx, u, uc, rec, out)
	}

	s.logger.WarnContext(ctx, "the manifests of the stream recorded no segment, falling back to its data",
		slog.String("namespace", u.namespace),
		slog.String("stream", string(u.stream)),
		slog.String("manifests", u.manifests()),
	)

	return s.streamData(ctx, u, out)
}

// streamManifests reads every manifest of a unit and sends the segments they
// record, returning how many were sent.
//
// The manifests are read in parallel as they are listed, and the listing is
// paced by the reading, so a stream with a manifest per partition is walked
// without its names being collected first.
func (s *Streamer) streamManifests(ctx context.Context, u *unit, rec *recorded, out chan<- Segment,
) (int64, error) {
	var recorded atomic.Int64

	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(s.options.concurrency)

	listErr := s.listManifests(ctx, u, func(f file) error {
		if u.stream == QueryStream {
			s.countQueryManifest(u, f)
		}

		g.Go(func() error {
			sent, err := s.streamManifest(gctx, u, f, rec, out)
			recorded.Add(sent)

			if err != nil {
				return s.manifestFailed(gctx, u, f, err)
			}

			s.stats.manifestsRead.Add(1)

			return nil
		})

		// A manifest that failed to be read ends the listing, so the failure
		// is not chased with more work. The failure itself comes out of the
		// group, which is why the listing merely stops here.
		if gctx.Err() != nil {
			return errStopListing
		}

		return nil
	})

	if err := g.Wait(); err != nil {
		return recorded.Load(), err
	}

	// A run canceled before anything failed has nothing to report but that.
	if err := ctx.Err(); err != nil {
		return recorded.Load(), err
	}

	if listErr != nil {
		return recorded.Load(), listErr
	}

	return recorded.Load(), nil
}

// streamManifest reads one manifest and sends the segments it records, as it
// walks the manifest, counting the records it records.
func (s *Streamer) streamManifest(ctx context.Context, u *unit, m file, rec *recorded, out chan<- Segment,
) (sent int64, err error) {
	if err := u.checkManifestName(m); err != nil {
		return 0, err
	}

	// A manifest a restore reads that could not be read whole leaves the
	// records it counts short. One the server skips by its name is not part
	// of them.
	defer func() {
		if err != nil {
			s.stats.recordsPartial.Store(true)
		}
	}()

	header, sent, err := s.walkManifest(ctx, u, m, func(recorded manifestSegment, seg Segment, round Round) error {
		s.stats.segments.Add(1)

		// What the manifests recorded of a directory is what the storage is
		// held against once they have all been read.
		rec.add(path.Dir(seg.Path), m.Path, seg.Path)

		if u.stream == QueryStream {
			s.stats.addQueryRecords(round, recorded.RecordCount)
		}

		seg.Round = round

		return send(ctx, out, seg)
	})
	if isManifestIssue(ctx, err) {
		rec.broke(m.Path)
	}

	if err != nil {
		return sent, err
	}

	if u.stream == ChangeStream {
		s.stats.addChangeRecords(header.Records, sent)
		s.reportChangeManifest(u, m, &header, sent)
	}

	return sent, nil
}

// manifestFailed records a manifest that could not be read. A broken manifest
// is something to report, not a reason to stop: the rest of the backup is still
// worth checking. A failure of the storage, or of a read the run stopped, is
// not an issue of the manifest, and is returned, which ends the run.
func (s *Streamer) manifestFailed(ctx context.Context, u *unit, m file, err error) error {
	if !isManifestIssue(ctx, err) {
		return err
	}

	s.reportIssue(u.stream, u.namespace, m.Path, err)

	s.logger.DebugContext(ctx, "manifest could not be read",
		slog.String("namespace", u.namespace),
		slog.String("manifest", m.Path),
		slog.Any("error", err),
	)

	return nil
}

// streamData sends the segments the data directories of a unit list, which is
// what is left when its manifests cannot be used.
func (s *Streamer) streamData(ctx context.Context, u *unit, out chan<- Segment) error {
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(s.options.concurrency)

	for _, partition := range u.partitions {
		g.Go(func() error {
			return s.streamPartition(gctx, u, partition, out)
		})
	}

	if len(u.loose) > 0 {
		g.Go(func() error {
			return s.streamLoose(gctx, u, out)
		})
	}

	return g.Wait()
}

// streamLoose sends the segments a data directory holds outside of its
// partitions, which were named while the partitions were.
func (s *Streamer) streamLoose(ctx context.Context, u *unit, out chan<- Segment) error {
	for _, f := range u.loose {
		if err := s.sendListed(ctx, u, f, out); err != nil {
			return err
		}
	}

	return nil
}

// streamPartition sends every segment of one partition to out.
func (s *Streamer) streamPartition(ctx context.Context, u *unit, partition string, out chan<- Segment) error {
	dir := u.partition(partition)

	err := s.store.listFiles(ctx, dir, false, func(f file) error {
		if !isSegment(f.Path) {
			return nil
		}

		return s.sendListed(ctx, u, f, out)
	})
	if err != nil {
		return fmt.Errorf("list segments of %s: %w", dir, err)
	}

	return nil
}

// sendListed sends a segment of a unit whose manifests recorded none. Its
// records are counted by no manifest, so the records the manifests record are
// short of what the backup holds.
func (s *Streamer) sendListed(ctx context.Context, u *unit, f file, out chan<- Segment) error {
	s.stats.segments.Add(1)
	s.stats.recordsPartial.Store(true)

	return send(ctx, out, u.segmentOf(f))
}

// unit is the smallest self contained part of a backup: a directory holding the
// segments of one stream of one namespace and the manifests describing them.
//
// A query stream is one unit, while a change stream is one unit per node, and
// what a unit is made of is discovered rather than assumed.
type unit struct {
	namespace string
	stream    Stream
	// root holds the data and manifest directories.
	root string
	// prefix is the path the backup was written under, which the segment
	// paths a manifest records start from.
	prefix string
	// backupID names the directory of the backup, which every segment path a
	// manifest records starts with.
	backupID string
	// partitions are the directories the segments are grouped in, or a single
	// empty name for a stream whose segments are walked as one directory.
	partitions []string
	// loose are the segments of the data directory itself, which a stream
	// grouping its segments in partitions is not expected to have. They were
	// named while the partitions were, so they cost no listing of their own.
	loose []file
}

// data locates the directory holding the segments of the unit.
func (u *unit) data() string {
	return path.Join(u.root, dataDir)
}

// manifests locates the directory holding the manifests of the unit.
func (u *unit) manifests() string {
	return path.Join(u.root, manifestDir)
}

// partition locates one partition directory of the unit.
func (u *unit) partition(name string) string {
	return path.Join(u.data(), name)
}

// segmentOf describes a listed file of the unit as a segment. It has the size
// the listing reported and no manifest, because nothing recorded it: it is
// there.
func (u *unit) segmentOf(f file) Segment {
	return Segment{
		Namespace: u.namespace,
		Stream:    u.stream,
		Path:      f.Path,
		Size:      f.Size,
	}
}

// checkManifestName refuses a manifest the server would skip. The server
// restores a partition from the query stream manifests named after it, and a
// node from the change stream manifest its name places in the node, and
// ignores any other, so what such a manifest records is never restored,
// however sound it is.
func (u *unit) checkManifestName(m file) error {
	var ok bool

	switch u.stream {
	case QueryStream:
		_, ok = partitionOfManifest(m.Path)
	case ChangeStream:
		_, _, ok = parseChangeManifest(m.Path)
	default:
		return nil
	}

	if !ok {
		return fmt.Errorf("%w: the server does not restore from a manifest named %q",
			ErrManifestUnusable, path.Base(m.Path))
	}

	return nil
}

// segmentOfRecord describes a segment a manifest records. It carries what the
// manifest promised of it, which is what a validator compares the storage
// against, and it is a segment whether or not the storage still holds it.
func (u *unit) segmentOfRecord(m file, header manifestHeader, recorded manifestSegment) (Segment, error) {
	segmentPath, err := recorded.resolve(u.prefix, u.backupID, u.data(), header.Partition)
	if err != nil {
		return Segment{}, err
	}

	if err := recorded.check(); err != nil {
		return Segment{}, err
	}

	return Segment{
		// The manifest knows which namespace it describes; the directory it
		// was found in is only what that namespace is called in the storage.
		Namespace:   cmp.Or(header.Namespace, u.namespace),
		Stream:      u.stream,
		Path:        segmentPath,
		Manifest:    m.Path,
		Checksum:    *recorded.Checksum,
		RecordCount: recorded.RecordCount,
		Size:        *recorded.Size,
	}, nil
}

// restoredUnits reads the commit record of the backup and discovers the units a
// restore of it reads. A restore reads the change stream of a strict backup,
// and never the change stream of a fuzzy one, which is only the leftover of a
// backup that fell back to its scan: it is not part of the backup, so it is not
// validated as if it were.
func (s *Streamer) restoredUnits(ctx context.Context) (units []unit, namespaces []string, err error) {
	commit, err := s.readCommit(ctx)
	if err != nil {
		return nil, nil, err
	}

	skipChange := commit.Fuzzy()
	s.stats.setCommit(&commit, skipChange)
	s.reportCommit(&commit)

	if skipChange {
		s.logger.InfoContext(ctx, "the backup is fuzzy, its change stream is not validated",
			slog.String("backupId", s.backupID),
		)
	}

	return s.units(ctx, skipChange)
}

// units discovers what the backup is made of: its namespaces, the streams of
// each of them and the partitions of each stream. It returns the units and the
// namespaces they belong to.
//
// This is the whole cost of finding the shape of a backup, and it does not
// depend on the number of segments: one listing names the namespaces, one names
// the streams, and one names the partitions of a stream.
func (s *Streamer) units(ctx context.Context, skipChange bool) ([]unit, []string, error) {
	namespaces, err := listDirs(ctx, s.store, namespacesRoot(s.dir))
	if err != nil {
		return nil, nil, fmt.Errorf("backup %s: %w", s.dir, err)
	}

	s.stats.namespaces.Store(int64(len(namespaces)))

	var units []unit

	for _, namespace := range namespaces {
		for _, stream := range streams {
			if skipChange && stream == ChangeStream {
				continue
			}

			found, err := s.streamUnits(ctx, namespace, stream)
			if err != nil {
				return nil, nil, err
			}

			units = append(units, found...)
		}
	}

	return units, namespaces, nil
}

// streamUnits discovers the units of one stream of one namespace. A stream
// holding its data directory itself is one unit; a stream holding a directory
// per node is one unit per node.
func (s *Streamer) streamUnits(ctx context.Context, namespace string, stream Stream) ([]unit, error) {
	root := streamRoot(s.dir, namespace, stream)

	children, err := listDirs(ctx, s.store, root)
	if err != nil {
		return nil, err
	}

	// A stream holding its data directory itself is one unit, whatever else it
	// holds beside it.
	if slices.Contains(children, dataDir) {
		return s.rootUnit(ctx, namespace, stream, root)
	}

	units := make([]unit, 0, len(children))

	for _, child := range children {
		if child == manifestDir {
			continue
		}

		sub := path.Join(root, child)

		grandChildren, err := listDirs(ctx, s.store, sub)
		if err != nil {
			return nil, err
		}

		// Anything else a stream directory may hold is not a unit and is left
		// alone rather than guessed at.
		if !isUnit(grandChildren) {
			continue
		}

		u, err := s.newUnit(ctx, namespace, stream, sub)
		if err != nil {
			return nil, err
		}

		units = append(units, u)
	}

	// A stream that holds manifests and nothing a unit could be made of is one
	// itself. That is what a namespace holding no records is backed up into,
	// and it is also what is left of a stream whose data was lost: its
	// manifests are then the only place the segments that are gone can still
	// be found, so they are read rather than passed over. A stream whose nodes
	// are the units is not one itself, whatever sits beside them.
	if len(units) == 0 && slices.Contains(children, manifestDir) {
		return s.rootUnit(ctx, namespace, stream, root)
	}

	return units, nil
}

// rootUnit is the single unit a stream that holds no directory per node is made
// of.
func (s *Streamer) rootUnit(ctx context.Context, namespace string, stream Stream, root string) ([]unit, error) {
	u, err := s.newUnit(ctx, namespace, stream, root)
	if err != nil {
		return nil, err
	}

	return []unit{u}, nil
}

// isUnit reports whether a directory holding these is a unit of a backup: one
// holding the segments of a stream, or the manifests describing segments that
// are gone or were never written.
func isUnit(children []string) bool {
	return slices.Contains(children, dataDir) || slices.Contains(children, manifestDir)
}

// newUnit reads one level of the data directory of a unit, which tells how its
// segments are laid out: grouped in partition directories, as a query stream
// writes them, or sitting in the data directory itself, as a change stream
// does.
func (s *Streamer) newUnit(ctx context.Context, namespace string, stream Stream, root string) (unit, error) {
	u := unit{namespace: namespace, stream: stream, root: root, prefix: s.prefix, backupID: s.backupID}
	flat := false

	err := s.store.listLevel(ctx, u.data(), func(entry levelEntry) error {
		if entry.IsDir {
			// An object storage holds a key with dot segments as it is, and
			// a directory named after one of them is not a partition: it
			// would be the data directory, or the unit, once joined.
			if entry.Name == currentDir || entry.Name == parentDir {
				return nil
			}

			u.partitions = append(u.partitions, entry.Name)

			return nil
		}

		if !isSegment(entry.Path) {
			return nil
		}

		// A data directory holding more segments than a level is worth
		// walking is one whose segments are not grouped at all, and walking
		// the rest of it here would cost what walking the backup costs.
		if len(u.loose) >= maxLooseSegments {
			flat = true

			return errStopListing
		}

		u.loose = append(u.loose, entry.file)

		return nil
	})
	if err != nil {
		return u, fmt.Errorf("list %s: %w", u.data(), err)
	}

	if flat || len(u.partitions) == 0 {
		// The data directory is walked as a whole, which covers the segments
		// sitting in it and anything grouped below it.
		u.partitions = []string{""}
		u.loose = nil
	}

	return u, nil
}

// stats counts what a run went through. It is written by every goroutine of a
// run, read by Stats at any time, and cleared when the next run starts.
type stats struct {
	mu         sync.Mutex
	commit     CommitRecord
	skipChange bool
	// queryByNS counts, per namespace, the query stream manifests a restore
	// reads, in total and per partition.
	queryByNS map[string]*queryManifestCount
	// changeNodes counts, per namespace, the nodes whose change stream a
	// restore reads.
	changeNodes map[string]int
	empty       []string

	namespaces     atomic.Int64
	manifestsFound atomic.Int64
	manifestsRead  atomic.Int64
	manifestIssues atomic.Int64
	segments       atomic.Int64
	superseded     atomic.Int64

	// baseRecords, incrRecords, unclassifiedRecords and changeRecords are what
	// the manifests a restore reads record, and recordsPartial tells that
	// some of them could not be counted.
	baseRecords         atomic.Int64
	incrRecords         atomic.Int64
	unclassifiedRecords atomic.Int64
	changeRecords       atomic.Int64
	recordsPartial      atomic.Bool

	// named is set once every segment of the run is named.
	named atomic.Bool
	// segmentsCounted, dirsToCount and dirsCounted are how far the count of
	// the segments the backup holds went, and counts, guarded by mu, is where
	// it is at for every unit while an estimate needs it.
	segmentsCounted atomic.Int64
	dirsToCount     atomic.Int64
	dirsCounted     atomic.Int64
	counts          []*unitCount
	// countDone is set once the count is over, and countErr, guarded by mu,
	// is why it failed.
	countDone atomic.Bool
	countErr  error
}

// reset clears what the previous run counted, so that a streamer can serve
// more than one run.
func (s *stats) reset() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.commit = CommitRecord{}
	s.skipChange = false
	s.queryByNS = nil
	s.changeNodes = nil
	s.empty = nil
	s.counts = nil
	s.countErr = nil

	for _, n := range []*atomic.Int64{
		&s.namespaces, &s.manifestsFound, &s.manifestsRead, &s.manifestIssues, &s.segments,
		&s.superseded, &s.segmentsCounted, &s.dirsToCount, &s.dirsCounted,
		&s.baseRecords, &s.incrRecords, &s.unclassifiedRecords, &s.changeRecords,
	} {
		n.Store(0)
	}

	s.named.Store(false)
	s.countDone.Store(false)
	s.recordsPartial.Store(false)
}

// addQueryRecords counts the records a manifest records for a query stream
// segment of round. A segment always holds a record, and every record takes a
// byte of it at least, so a count below one or above the size of the largest
// segment is a count the manifest does not record, and leaves the records
// short instead of skewing them.
func (s *stats) addQueryRecords(round Round, records int64) {
	if records <= 0 || records > maxSegmentRecords {
		s.recordsPartial.Store(true)

		return
	}

	switch round {
	case RoundBase:
		s.baseRecords.Add(records)
	case RoundIncremental:
		s.incrRecords.Add(records)
	default:
		s.unclassifiedRecords.Add(records)
	}
}

// addChangeRecords counts the records a change stream manifest records for all
// of its segments, segments of them, nil when it records no count. A manifest
// that records no count, a negative one, or more records than its segments can
// hold, leaves the records short.
func (s *stats) addChangeRecords(records *int64, segments int64) {
	if records == nil || *records < 0 || *records > segments*maxSegmentRecords {
		s.recordsPartial.Store(true)

		return
	}

	s.changeRecords.Add(*records)
}

// setCounts records the count of every unit, which the estimate is made of.
func (s *stats) setCounts(counts []*unitCount) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.counts = counts
}

// countFailed records why the count of the segments the backup holds failed.
func (s *stats) countFailed(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.countErr = err
}

// queryManifestCount is how many query stream manifests a restore reads for one
// namespace.
type queryManifestCount struct {
	total        int
	perPartition [segment.PartitionCount]int
}

// addQueryManifest counts one query stream manifest of a partition and returns
// how many the partition has so far.
func (s *stats) addQueryManifest(namespace string, partition int) int {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.queryByNS == nil {
		s.queryByNS = make(map[string]*queryManifestCount)
	}

	count, ok := s.queryByNS[namespace]
	if !ok {
		count = &queryManifestCount{}
		s.queryByNS[namespace] = count
	}

	count.total++
	count.perPartition[partition]++

	return count.perPartition[partition]
}

// queryManifests returns how many query stream manifests a namespace has.
func (s *stats) queryManifests(namespace string) int {
	s.mu.Lock()
	defer s.mu.Unlock()

	if count, ok := s.queryByNS[namespace]; ok {
		return count.total
	}

	return 0
}

// addChangeNode counts one node whose change stream a restore reads and
// returns how many the namespace has so far.
func (s *stats) addChangeNode(namespace string) int {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.changeNodes == nil {
		s.changeNodes = make(map[string]int)
	}

	s.changeNodes[namespace]++

	return s.changeNodes[namespace]
}

// setEmptyNamespaces records the namespaces a restore finds no query stream
// manifest for.
func (s *stats) setEmptyNamespaces(namespaces []string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.empty = namespaces
}

// commitRecord returns the commit record of the backup.
func (s *stats) commitRecord() CommitRecord {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.commit
}

// setCommit records the commit record of the backup and whether its change
// stream is skipped.
func (s *stats) setCommit(commit *CommitRecord, skipChange bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.commit = *commit
	s.skipChange = skipChange
}

// snapshot copies what has been counted so far.
func (s *stats) snapshot() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()

	// The flags are read before the values they tell final: a value written
	// before its flag is set is then read whole.
	done := s.countDone.Load()
	named := s.named.Load()
	counted := s.segmentsCounted.Load()

	// A count that failed still has the units it got through, which estimate
	// the ones it did not.
	estimate := counted
	if s.counts != nil && (!done || s.countErr != nil) {
		estimate = max(estimateSegments(s.counts), counted)
	}

	return Stats{
		Namespaces:     s.namespaces.Load(),
		ManifestsFound: s.manifestsFound.Load(),
		ManifestsRead:  s.manifestsRead.Load(),
		ManifestIssues: s.manifestIssues.Load(),
		Segments:       s.segments.Load(),

		Named:              named,
		SegmentsCounted:    counted,
		SegmentsEstimate:   estimate,
		DirectoriesToCount: s.dirsToCount.Load(),
		DirectoriesCounted: s.dirsCounted.Load(),
		CountDone:          done,
		CountErr:           s.countErr,

		ManifestsSuperseded: s.superseded.Load(),
		Commit:              s.commit,
		EmptyNamespaces:     slices.Clone(s.empty),
		ChangeStreamSkipped: s.skipChange,

		ManifestRecords: ManifestRecords{
			BaseRound:        s.baseRecords.Load(),
			IncrementalRound: s.incrRecords.Load(),
			Unclassified:     s.unclassifiedRecords.Load(),
			ChangeStream:     s.changeRecords.Load(),
		},
		ManifestRecordsPartial: s.recordsPartial.Load(),
	}
}

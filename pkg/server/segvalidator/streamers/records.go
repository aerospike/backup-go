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
	"log/slog"
	"sync"
	"sync/atomic"

	"golang.org/x/sync/errgroup"
)

// countManifestRecords reads every manifest a restore reads, counting the
// records they record into the stats. A sampled run calls it over every unit,
// so that it tells the size of the whole backup, and draws its sample out of
// the same pass: every segment a manifest of a unit records is offered to the
// sample of the unit in samples, which may be nil, as may any of its samples.
// A run over every segment counts the records as it names the segments, see
// streamManifest. Only manifests are downloaded, each of them once. counts are
// the counts of the segments of units, which tell whether a unit whose
// manifests record no segment holds segments no manifest counts the records of.
//
// It is also what checks the manifests of a sampled run the way a run over
// every segment checks them: it lists every manifest, counting what it finds,
// and reports every issue the manifests have, so that each of them is reported
// once.
//
// The units are counted at the same time, and the manifests of all of them
// are read out of one pool of concurrency readers, so the count runs at most
// concurrency units and concurrency manifest reads at once, however many units
// the backup has. A storage that fails to list or serve a manifest, once its
// downloads are retried, stops the count, and the run with it, as it stops a
// run over every segment: the backup cannot be read, and the issues of what
// was not read would go unreported. A run that is canceled, or whose handler
// fails, is stopped all the same.
func (s *Streamer) countManifestRecords(ctx context.Context, units []unit, counts []*unitCount,
	samples []*unitSample,
) error {
	readers := newLimiter(s.options.concurrency)

	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(s.options.concurrency)

	for i := range units {
		u, uc := &units[i], counts[i]

		var us *unitSample
		if samples != nil {
			us = samples[i]
		}

		g.Go(func() error {
			if err := s.countUnitRecords(gctx, u, uc, us, readers); err != nil {
				return fmt.Errorf("failed to count the records of the manifests of %s: %w", u.manifests(), err)
			}

			return nil
		})
	}

	if err := g.Wait(); err != nil {
		return err
	}

	return ctx.Err()
}

// countUnitRecords reads every manifest of one unit a restore reads and counts
// the records it records. The manifests are read in parallel as they are
// listed, each one by a reader taken from readers, which the listing waits
// for, and it stops on the first failure the storage reports. The segments the
// manifests record are offered to us.
func (s *Streamer) countUnitRecords(ctx context.Context, u *unit, uc *unitCount, us *unitSample,
	readers *limiter,
) error {
	var (
		recorded atomic.Int64
		reading  sync.WaitGroup
	)

	unitCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)

	listErr := s.listManifests(unitCtx, u, func(f file) error {
		if u.stream == QueryStream {
			s.countQueryManifest(u, f)
		}

		us.listed()

		// A manifest that failed to be read ends the listing, so the failure
		// is not chased with more work.
		if readers.acquire(unitCtx) != nil {
			return errStopListing
		}

		reading.Go(func() {
			defer readers.release()

			segments, err := s.countManifest(unitCtx, u, f, us)
			recorded.Add(segments)

			if err != nil {
				cancel(err)
			}
		})

		return nil
	})

	reading.Wait()

	// The first failure of a read is what stopped the unit; the unit stopped
	// by the run has nothing to report but that.
	if cause := context.Cause(unitCtx); unitCtx.Err() != nil && cause != nil && ctx.Err() == nil {
		return cause
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	if listErr != nil {
		return listErr
	}

	if recorded.Load() > 0 {
		return nil
	}

	return s.checkUncountedData(ctx, u, uc)
}

// checkUncountedData marks the records short when a unit whose manifests record
// no segment holds segments all the same, as a run over every segment does when
// it falls back to the data directories of the unit. When the storage failed to
// list the unit itself, what the unit holds is unknown, and the backup cannot be
// read: that is the error returned, which ends the run. When the count gave up
// on the unit for another unit failing, what it holds is unknown too, but the
// storage did not refuse it: the records are marked short of what it may hold.
func (s *Streamer) checkUncountedData(ctx context.Context, u *unit, uc *unitCount) error {
	segments, ok, listErr, err := uc.total(ctx)
	if err != nil {
		return err
	}

	if !ok {
		if err := ctx.Err(); err != nil {
			return err
		}

		if listErr == nil {
			s.stats.recordsPartial.Store(true)

			return nil
		}

		return fmt.Errorf("failed to count the segments of %s: %w", u.data(), storageErr(listErr))
	}

	if segments > 0 {
		s.stats.recordsPartial.Store(true)
	}

	return nil
}

// countManifest counts the records one manifest records, and reports it when a
// restore trips over it. A manifest the server skips by its name is reported
// and not counted, as a restore does not apply it, and one that cannot be read
// is reported and leaves the count short without stopping it. A failure of the
// storage, or of a read the run stopped, is not an issue of the manifest, and
// is returned.
//
// It returns the number of segments the manifest records, which are counted,
// and offered to us, whether or not it was read whole.
func (s *Streamer) countManifest(ctx context.Context, u *unit, m file, us *unitSample) (int64, error) {
	if err := u.checkManifestName(m); err != nil {
		s.reportIssue(u.stream, u.namespace, m.Path, err)

		return 0, nil
	}

	segments, err := s.readManifestRecords(ctx, u, m, us)

	switch {
	case err == nil:
		s.stats.manifestsRead.Add(1)

		return segments, nil
	case isManifestIssue(ctx, err):
		s.stats.recordsPartial.Store(true)
		s.reportIssue(u.stream, u.namespace, m.Path, err)

		s.logger.DebugContext(ctx, "manifest could not be read to count its records",
			slog.String("namespace", u.namespace),
			slog.String("manifest", m.Path),
			slog.Any("error", err),
		)

		return segments, nil
	default:
		return segments, err
	}
}

// readManifestRecords reads one manifest and counts the records it records the
// way a run over every segment does: the query stream segments by the round
// they are told to belong to, as they are walked, and the change stream from
// the count of the manifest, once it was read whole. Every segment walked is
// offered to us, described by what the whole manifest says once it is walked.
// It returns the number of segments it walked.
func (s *Streamer) readManifestRecords(ctx context.Context, u *unit, m file, us *unitSample) (int64, error) {
	// The header is filled in once the manifest is walked, so the segments
	// the sample keeps are described by all of it.
	whole := new(manifestHeader)

	header, segments, err := s.walkManifest(ctx, u, m, func(recorded manifestSegment, seg Segment, round Round) error {
		if u.stream == QueryStream {
			s.stats.addQueryRecords(round, recorded.RecordCount)
		}

		us.offer(whole, recorded, &seg, round)

		return nil
	})

	*whole = header

	if err != nil {
		return segments, err
	}

	if u.stream == ChangeStream {
		s.stats.addChangeRecords(header.Records, segments)
	}

	return segments, nil
}

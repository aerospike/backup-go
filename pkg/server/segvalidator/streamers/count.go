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
	"cmp"
	"context"
	"errors"
	"fmt"
	"hash/maphash"
	"path"
	"slices"
	"strings"
	"sync"

	"golang.org/x/sync/errgroup"
)

// A run tells how big the backup is, whatever part of it the run names: a
// sample names a handful of segments, and a run over every segment names the
// ones the manifests record, a missing one included. Either way the segments
// the data directories of the streams a restore reads hold are counted next to
// the naming, by listing the directories without downloading anything.
//
// The count does not fail the run when the storage refuses a listing: a backup
// whose segments were named and checked is worth a report even when its size
// could not be told. A run that is canceled is canceled all the same.
//
// What the count keeps depends on the run:
//
//   - A sample keeps the number of segments of every unit, never waits for
//     the count until it is done naming, and lists the units holding the
//     fewest directories first: a change stream keeps all the segments of a
//     node in one directory, and listing the largest directories early keeps
//     the count from ending on one long listing.
//   - A run over every segment also keeps the number of segments of every
//     directory of a unit, which is what finding the segments no manifest
//     names needs. Before looking for them it waits for the count of the
//     unit, so the data is listed once, and the units are counted in the order
//     they are named, so it never waits for a unit counted last. That is one
//     number per directory, not per segment, let go of once the unit is named.

// ErrNotCounted is the count error of a run that did not count the segments
// and has no failure to tell why: a sample of no segment, or a run of a
// streamer that does not count. A run that failed before it counted reports
// that failure instead. Either way the size of the backup is unknown rather
// than zero.
var ErrNotCounted = errors.New("the segments of the backup were not counted")

// unitCount is what the count found in the data directories of one unit.
type unitCount struct {
	// done is closed once every directory of the unit is listed, or the count
	// gave up on the unit.
	done chan struct{}
	// keep tells that the segments of every directory are kept. It is set
	// once, before the count starts.
	keep bool

	mu sync.Mutex
	// partitions is the number of directories of the unit, and listed the
	// number of them listed so far.
	partitions int
	listed     int
	// segments is the number of segments of the directories listed so far,
	// and loose the number of the segments the unit holds outside of them.
	segments int64
	loose    int64
	// dirs is what every directory below the unit holds, keyed by the
	// directory, while they are kept.
	dirs map[string]dirSegments
	// closed tells that done is closed, and gaveUp that the count did not get
	// through the unit.
	closed bool
	gaveUp bool
	// listErr is the first failure of a listing of the unit itself, as
	// opposed to the count giving up on the unit for a listing of another
	// unit failing.
	listErr error
}

// newUnitCounts prepares the count of units, keeping the segments of every
// directory when keep is set.
func newUnitCounts(units []unit, keep bool) []*unitCount {
	counts := make([]*unitCount, len(units))

	for i := range units {
		uc := &unitCount{
			done:       make(chan struct{}),
			keep:       keep,
			partitions: len(units[i].partitions),
			// The loose segments were named while the partitions were, so
			// they are counted without listing anything.
			loose: int64(len(units[i].loose)),
		}

		if keep {
			uc.dirs = make(map[string]dirSegments)
		}

		// A unit without a directory to list is counted already.
		if uc.partitions == 0 {
			uc.finish(false)
		}

		counts[i] = uc
	}

	return counts
}

// finish closes done, telling whether the count gave up on the unit. A unit
// given up on keeps no directory, as nothing will read them. The caller holds
// mu, or is the only one holding uc.
func (uc *unitCount) finish(gaveUp bool) {
	if uc.closed {
		return
	}

	uc.closed = true
	uc.gaveUp = gaveUp

	if gaveUp {
		uc.dirs = nil
	}

	close(uc.done)
}

// add records the segments of one listed directory. The segments of each
// directory are dropped when the unit keeps none: a sample keeps none at all,
// and a unit named before its count is over has let go of them already.
func (uc *unitCount) add(segments int64, byDir map[string]dirSegments) {
	uc.mu.Lock()
	defer uc.mu.Unlock()

	if uc.dirs != nil {
		for dir, found := range byDir {
			uc.dirs[dir] = uc.dirs[dir].merge(found)
		}
	}

	uc.segments += segments
	uc.listed++

	if uc.listed == uc.partitions {
		uc.finish(false)
	}
}

// fail records that a listing of the unit failed with err. The count gives up
// on the unit once it is over.
func (uc *unitCount) fail(err error) {
	uc.mu.Lock()
	defer uc.mu.Unlock()

	if uc.listErr == nil {
		uc.listErr = err
	}
}

// giveUp marks the unit as one the count did not get through. A unit counted
// in full keeps its count.
func (uc *unitCount) giveUp() {
	uc.mu.Lock()
	defer uc.mu.Unlock()

	uc.finish(true)
}

// wait waits for the unit to be counted and returns the segments of each of its
// directories. ok is false when the count gave up on the unit or kept nothing,
// which leaves the listing to the caller.
func (uc *unitCount) wait(ctx context.Context) (byDir map[string]dirSegments, ok bool, err error) {
	select {
	case <-uc.done:
	case <-ctx.Done():
		return nil, false, ctx.Err()
	}

	uc.mu.Lock()
	defer uc.mu.Unlock()

	if uc.gaveUp || !uc.keep {
		return nil, false, nil
	}

	return uc.dirs, true, nil
}

// total waits for the unit to be counted and returns the number of segments it
// holds. ok is false when the count gave up on the unit, which leaves the
// number unknown; listErr is then the failure of the listing of the unit
// itself, or nil when the count gave up on it for another unit failing.
func (uc *unitCount) total(ctx context.Context) (segments int64, ok bool, listErr, err error) {
	select {
	case <-uc.done:
	case <-ctx.Done():
		return 0, false, nil, ctx.Err()
	}

	uc.mu.Lock()
	defer uc.mu.Unlock()

	if uc.gaveUp {
		return 0, false, uc.listErr, nil
	}

	return uc.segments + uc.loose, true, nil, nil
}

// release lets go of the segments of each directory once the unit is named.
func (uc *unitCount) release() {
	uc.mu.Lock()
	defer uc.mu.Unlock()

	uc.dirs = nil
}

// unitProgress is how far the count of one unit went.
type unitProgress struct {
	segments, loose    int64
	listed, partitions int
}

// progress is how far the count of the unit went.
func (uc *unitCount) progress() unitProgress {
	uc.mu.Lock()
	defer uc.mu.Unlock()

	return unitProgress{
		segments:   uc.segments,
		loose:      uc.loose,
		listed:     uc.listed,
		partitions: uc.partitions,
	}
}

// tally is what the units of one kind tell about the directories of that kind
// still to list: how many segments the directories listed held, and how many
// directories of units not listed at all are left.
type tally struct {
	segments, listed, pending int64
}

// extrapolate estimates the segments of the pending directories from the ones
// listed.
func (t *tally) extrapolate() int64 {
	if t.listed == 0 {
		return 0
	}

	return t.segments * t.pending / t.listed
}

// estimateSegments estimates the number of segments the count of units ends
// on, from how far it went.
//
// Directories differ in size: a change stream keeps all the segments of a node
// in one, while a query stream spreads them over thousands of partitions of
// similar size. So a unit partly listed is extrapolated from its own
// directories alone, and a unit not listed at all from the units of its own
// kind, a single directory or several, that were. The loose segments are known
// and taken as they are.
func estimateSegments(counts []*unitCount) int64 {
	var (
		estimate        int64
		single, several tally
	)

	for _, uc := range counts {
		p := uc.progress()

		t := &single
		if p.partitions > 1 {
			t = &several
		}

		estimate += p.loose

		switch {
		case p.listed == p.partitions:
			estimate += p.segments
		case p.listed > 0:
			estimate += p.segments * int64(p.partitions) / int64(p.listed)
		default:
			t.pending += int64(p.partitions)

			continue
		}

		t.segments += p.segments
		t.listed += int64(p.listed)
	}

	return estimate + single.extrapolate() + several.extrapolate()
}

// nameAndCount names the segments of units with name, and counts the segments
// units hold at the same time, into counts. closeOut is called as soon as the
// naming is over, which may be well before the count is, and nameAndCount
// returns once both are. fewestDirsFirst orders the count of a sample, see the
// top of this file.
func (s *Streamer) nameAndCount(ctx context.Context, units []unit, counts []*unitCount, fewestDirsFirst bool,
	closeOut func(), name func(ctx context.Context) error,
) error {
	s.stats.setCounts(counts)

	g, gctx := errgroup.WithContext(ctx)

	// The naming may reorder the units, so the count is given its own copy of
	// them. Only the slice is copied: both only read what a unit holds.
	toCount := slices.Clone(units)

	g.Go(func() error {
		s.countSegments(gctx, toCount, counts, fewestDirsFirst)

		// A count the storage refused does not fail the run, but a run
		// canceled while counting is canceled.
		return ctx.Err()
	})

	g.Go(func() error {
		defer closeOut()

		if err := name(gctx); err != nil {
			return err
		}

		s.stats.named.Store(true)

		return nil
	})

	return g.Wait()
}

// countSegments counts the segments the data directories of units hold, and
// records the count, or why it failed, in the stats and in counts.
func (s *Streamer) countSegments(ctx context.Context, units []unit, counts []*unitCount, fewestDirsFirst bool) {
	defer s.stats.countDone.Store(true)

	var dirs int64

	order := make([]int, len(units))
	for i := range units {
		order[i] = i
		dirs += int64(len(units[i].partitions))
		s.stats.segmentsCounted.Add(int64(len(units[i].loose)))
	}

	if fewestDirsFirst {
		slices.SortStableFunc(order, func(a, b int) int {
			return cmp.Compare(len(units[a].partitions), len(units[b].partitions))
		})
	}

	s.stats.dirsToCount.Store(dirs)

	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(s.options.concurrency)

listing:
	for _, i := range order {
		u, uc := &units[i], counts[i]

		for _, partition := range u.partitions {
			// A failed listing ends the count, so no more of them are started.
			if gctx.Err() != nil {
				break listing
			}

			g.Go(func() error {
				return s.countPartition(gctx, u, uc, partition)
			})
		}
	}

	// A count stopped by a canceled run, with no listing failing, is not a
	// count that got through either.
	err := g.Wait()
	if err == nil {
		err = ctx.Err()
	}

	// Why the count failed is recorded before the units it did not get
	// through are given up on, so a unit waiting for its count finds it.
	if err != nil {
		// What was counted is kept for the estimate of what was not.
		s.stats.countFailed(err)
	}

	// The units the count did not get through are given up on, so nothing
	// waits for them.
	for _, uc := range counts {
		uc.giveUp()
	}

	if err != nil {
		return
	}

	// A count that is done needs no estimate, and lets go of the units.
	s.stats.setCounts(nil)
}

// countPartition counts the segments of one partition. Unlike a listing
// drawing a sample from the data, it is not bounded by the scan limit, because
// it is the size of the partition that is wanted.
func (s *Streamer) countPartition(ctx context.Context, u *unit, uc *unitCount, partition string) error {
	segments, byDir, err := s.segmentsByDir(ctx, u, partition, uc.keep)
	if err != nil {
		err = fmt.Errorf("failed to count segments of %s: %w", u.partition(partition), err)
		uc.fail(err)

		return err
	}

	uc.add(segments, byDir)
	s.stats.segmentsCounted.Add(segments)
	s.stats.dirsCounted.Add(1)

	return nil
}

// segmentsByDir lists one partition and returns the number of segments it
// holds and, when byDir is set, which of them each directory below it holds.
// Only the paths are listed, which a local directory hands over without
// reading anything about every file.
//
// A path is a key an object storage holds as it is, so one with dot segments
// may name a directory outside of the partition once cleaned. It is counted,
// as the storage holds it under the partition, but no directory outside of
// the partition is kept: that would have the run look into another backup.
func (s *Streamer) segmentsByDir(ctx context.Context, u *unit, partition string, byDir bool,
) (segments int64, dirs map[string]dirSegments, err error) {
	root := u.partition(partition)

	if byDir {
		dirs = make(map[string]dirSegments)
	}

	err = s.store.listPaths(ctx, root, func(p string) error {
		if !isSegment(p) {
			return nil
		}

		segments++

		if dir := path.Dir(p); dirs != nil && isBelow(dir, root) {
			dirs[dir] = dirs[dir].with(p)
		}

		return nil
	})
	if err != nil {
		return 0, nil, err
	}

	return segments, dirs, nil
}

// dirSegments is which segments one directory holds, told without keeping
// their names: how many there are, and the sum of the hashes of their paths.
// Two directories holding the same segments have the same of both, and two
// holding different ones, as many of them as they may be, all but never have
// the same sum.
type dirSegments struct {
	count int
	names uint64
}

// segmentPathSeed seeds the hashes of the paths of segments, which are
// compared within one process only.
var segmentPathSeed = maphash.MakeSeed()

// with returns d holding the segment at segmentPath too.
func (d dirSegments) with(segmentPath string) dirSegments {
	return dirSegments{count: d.count + 1, names: d.names + maphash.String(segmentPathSeed, segmentPath)}
}

// merge returns d holding the segments of other too.
func (d dirSegments) merge(other dirSegments) dirSegments {
	return dirSegments{count: d.count + other.count, names: d.names + other.names}
}

// isBelow reports whether dir is root or a directory below it.
func isBelow(dir, root string) bool {
	return dir == root || strings.HasPrefix(dir, root+"/")
}

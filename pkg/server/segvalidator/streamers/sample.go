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
	"container/heap"
	"context"
	"fmt"
	"log/slog"
	"math"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"

	"golang.org/x/sync/errgroup"
)

// goldenRatio spreads the seed of a run over the pieces of work it is made of.
// It is the odd constant a Fibonacci hash multiplies by.
const goldenRatio = 0x9E37_79B9_7F4A_7C15

// StreamSample sends n segments of the backup, picked at random, to out and
// closes it before returning.
//
// The sample is drawn in the one pass that reads every manifest a restore
// reads, which the count of the records makes anyway, see records.go: every
// manifest is downloaded once, and every segment it records is a candidate.
// Every segment is given a priority hashed from the seed of the streamer and
// its path, and each namespace and stream keeps the n segments of the lowest
// priority it met, so the sample is uniform over every segment the manifests
// record, does not depend on the order the manifests are read in, and is the
// same for the same seed. A stream whose manifests record no segment is
// sampled from the segments its data directories list, so that a backup
// missing its metadata is still checked rather than silently skipped. When
// recordedOnly is set, such a stream is left out of the sample instead, and its
// share is asked of the streams whose manifests record segments: a caller that
// only checks segments against their manifests has nothing to check a segment
// no manifest records against.
//
// The sample is spread over the namespaces and streams of the backup: every one
// of them is asked for its share of n, and what one of them cannot give is
// asked of the ones that have more, so the sample is as large as n or as the
// backup, whichever is smaller. It is sent once every manifest has been read.
//
// While the sample is drawn, the segments the backup holds are counted, see
// count.go. out is closed as soon as the sample is sent, and StreamSample
// returns once the count is done too, reporting it in Stats.SegmentsCounted,
// along with the records the manifests record in Stats.ManifestRecords.
//
// The manifest issues the run meets are the ones of every manifest a restore
// reads; each of them is reported once. So are the issues of a stream as a
// whole, which a run over every segment reports too, once every manifest has
// been listed.
//
// As in StreamAll, the commit record is read first and decides whether the
// change stream is part of the backup, and what the run learns is handed to
// handlers as it is learned. As StreamAll, it serves one run at a time.
func (s *Streamer) StreamSample(ctx context.Context, n int, recordedOnly bool, out chan<- Segment,
	handlers Handlers,
) error {
	runCtx, end, err := s.startRun(ctx, handlers)
	if err != nil {
		close(out)

		return err
	}
	defer end()

	return s.runErr(ctx, s.streamSample(runCtx, n, recordedOnly, out))
}

// streamSample is StreamSample once the run is started.
func (s *Streamer) streamSample(ctx context.Context, n int, recordedOnly bool, out chan<- Segment) error {
	closeOut := sync.OnceFunc(func() { close(out) })
	defer closeOut()

	// A run that ends before counting leaves the count over, and failed.
	defer s.stats.countDone.Store(true)

	if n <= 0 {
		s.stats.named.Store(true)
		s.stats.countFailed(ErrNotCounted)

		return nil
	}

	units, namespaces, err := s.restoredUnits(ctx)
	if err != nil {
		s.stats.countFailed(err)

		return err
	}

	// A backup of a namespace that held no records has no unit to draw from,
	// and a sample of nothing is nothing rather than a share of it. Neither
	// has it anything to count, but its namespaces are what a restore finds
	// them to be all the same.
	if len(units) == 0 {
		s.checkEmptyNamespaces(namespaces)
		s.stats.named.Store(true)

		return nil
	}

	counts := newUnitCounts(units, false)
	samples := newUnitSamples(len(units), n, s.options.seed)

	// The sample is drawn while the manifests are read, so it is sent once
	// all of them are.
	read := make(chan struct{})

	g, gctx := errgroup.WithContext(ctx)

	g.Go(func() error {
		if err := s.countManifestRecords(gctx, units, counts, samples); err != nil {
			return err
		}

		// Which namespaces a restore finds no query stream manifest for is
		// known once every manifest has been listed.
		s.checkEmptyNamespaces(namespaces)
		close(read)

		return nil
	})

	g.Go(func() error {
		return s.nameAndCount(gctx, units, counts, true, closeOut, func(ctx context.Context) error {
			select {
			case <-read:
			case <-ctx.Done():
				return ctx.Err()
			}

			return s.sendSample(ctx, units, samples, n, recordedOnly, out)
		})
	})

	return g.Wait()
}

// sendSample sends n segments picked out of units to out, once samples hold
// what the manifests of the units record.
func (s *Streamer) sendSample(ctx context.Context, units []unit, samples []*unitSample, n int,
	recordedOnly bool, out chan<- Segment,
) error {
	picked, err := s.drawSample(ctx, units, samples, n, recordedOnly)
	if err != nil {
		return err
	}

	for _, seg := range picked {
		s.stats.segments.Add(1)

		if err := send(ctx, out, seg); err != nil {
			return err
		}
	}

	return nil
}

// drawSample picks n segments out of units: as many of every unit as quotas
// plans, and what a unit cannot give out of the units that have more to give.
//
// The units whose manifests record a segment give the segments of the lowest
// priority their samples hold, so what they can give is known upfront. The
// others are sampled from their data directories, and give what those hold,
// unless recordedOnly is set: they then give nothing, and their share is asked
// of the units whose manifests record a segment.
func (s *Streamer) drawSample(ctx context.Context, units []unit, samples []*unitSample, n int,
	recordedOnly bool,
) ([]Segment, error) {
	planned := plan(units, n, s.options.seed)

	given := make([]int, len(units))
	spare := make([]int, len(units))
	fromData := make([]int, 0, len(units))

	var short int

	for i := range units {
		held := samples[i].len()
		if held == 0 {
			if recordedOnly {
				short += planned[i]
				s.logUnsampledData(ctx, &units[i], samples[i])

				continue
			}

			fromData = append(fromData, i)

			continue
		}

		given[i] = min(planned[i], held)
		spare[i] = held - given[i]
		short += planned[i] - given[i]
	}

	short = redistribute(given, spare, short)
	picked := make([][]Segment, len(units))
	asked := make([]int, len(units))

	// A unit sampled from its data does not know what it holds before it is
	// listed, so what is still missing is asked of each of them in turn, on
	// top of its own share.
	for _, i := range fromData {
		quota := planned[i] + short
		if quota == 0 {
			continue
		}

		u := &units[i]
		if samples[i].manifests.Load() > 0 {
			s.logger.WarnContext(ctx, "no manifest of the stream records a segment, falling back to its data",
				slog.String("namespace", u.namespace),
				slog.String("stream", string(u.stream)),
				slog.String("manifests", u.manifests()),
			)
		}

		segments, err := s.sampleFromData(ctx, u, quota, seedFor(s.options.seed, i))
		if err != nil {
			return nil, err
		}

		picked[i] = segments
		asked[i] = quota
		short = quota - len(segments)
	}

	// What the data could not give is asked of the manifests again, and what
	// they cannot give either of the units sampled from their data before the
	// one that ran short.
	short = redistribute(given, spare, short)

	if err := s.refillFromData(ctx, units, fromData, asked, picked, short); err != nil {
		return nil, err
	}

	for i := range units {
		if given[i] > 0 {
			picked[i] = samples[i].lowest(&units[i], given[i])
		}
	}

	return slices.Concat(picked...), nil
}

// logUnsampledData tells that a unit whose manifests record no segment is left
// out of the sample, when it has manifests all the same.
func (s *Streamer) logUnsampledData(ctx context.Context, u *unit, sample *unitSample) {
	if sample.manifests.Load() == 0 {
		return
	}

	s.logger.WarnContext(ctx, "no manifest of the stream records a segment, it is not sampled",
		slog.String("namespace", u.namespace),
		slog.String("stream", string(u.stream)),
		slog.String("manifests", u.manifests()),
	)
}

// refillFromData asks the units sampled from their data for short more
// segments, on top of what they gave when asked for asked of them. Only a unit
// that gave all it was asked for, or was asked for nothing, may hold more, and
// it is sampled again for its larger quota, which keeps its sample uniform; a
// unit that gave less than asked gave all it holds already, or all a listing
// within the scan limit finds, see sampleFromData.
func (s *Streamer) refillFromData(ctx context.Context, units []unit, fromData, asked []int,
	picked [][]Segment, short int,
) error {
	for _, i := range fromData {
		if short == 0 {
			return nil
		}

		gave := len(picked[i])
		if gave < asked[i] {
			continue
		}

		segments, err := s.sampleFromData(ctx, &units[i], gave+short, seedFor(s.options.seed, i))
		if err != nil {
			return err
		}

		picked[i] = segments
		short -= len(segments) - gave
	}

	return nil
}

// plan is quotas over units visited in an order drawn from seed, so that a
// sample smaller than the number of units does not always cover the same ones
// of those holding as many partitions.
func plan(units []unit, n int, seed uint64) []int {
	order := make([]int, len(units))
	for i := range order {
		order[i] = i
	}

	shuffle(order, substream(seed, 0))

	shuffled := make([]unit, len(units))
	for j, i := range order {
		shuffled[j] = units[i]
	}

	planned := make([]int, len(units))
	for j, quota := range quotas(shuffled, n) {
		planned[order[j]] = quota
	}

	return planned
}

// redistribute hands short more segments to the units with spare ones, in
// equal parts as far as they have them, and returns what none of them had.
// given and spare are what every unit gives and could give on top of it.
func redistribute(given, spare []int, short int) int {
	for short > 0 {
		open := 0

		for i := range spare {
			if spare[i] > 0 {
				open++
			}
		}

		if open == 0 {
			break
		}

		for i := range spare {
			if spare[i] == 0 || short == 0 {
				continue
			}

			part := min(spare[i], share(short, open))
			open--

			given[i] += part
			spare[i] -= part
			short -= part
		}
	}

	return short
}

// quotas splits a sample of n segments over the units of a backup.
//
// Most of it goes where most of the data is, which is what a sample meant to
// stand for the backup should do: the units are weighted by the number of
// partitions they hold, so a namespace scanned into four thousand of them
// carries the sample.
//
// A unit is never left with a token segment though. Every one of them is
// guaranteed a quarter of an equal share, because the change stream of a node
// is a single directory however much it holds, and weighing it by its one
// partition would leave a stream of any size checked by one segment. Asking a
// small unit for more than it holds costs nothing: what it cannot give is
// handed to the units that have more.
func quotas(units []unit, n int) []int {
	planned := make([]int, len(units))

	// A sample smaller than the number of units cannot cover them all, so it
	// covers the widest of them, where most of the data is.
	if n <= len(units) {
		for _, i := range byWidth(units)[:n] {
			planned[i] = 1
		}

		return planned
	}

	guaranteed := max(n/(4*len(units)), 1)
	partitions := 0

	for i := range units {
		planned[i] = guaranteed
		partitions += len(units[i].partitions)
	}

	rest := n - guaranteed*len(units)
	handed := 0

	for i := range units {
		part := rest * len(units[i].partitions) / partitions
		planned[i] += part
		handed += part
	}

	// What the division dropped goes to the unit holding the most partitions,
	// which is the one the sample is mostly drawn from anyway.
	if handed < rest {
		planned[widest(units)] += rest - handed
	}

	return planned
}

// widest is the unit holding the most partitions.
func widest(units []unit) int {
	return byWidth(units)[0]
}

// byWidth are the units, as indexes into them, from the one holding the most
// partitions to the one holding the fewest.
func byWidth(units []unit) []int {
	order := make([]int, len(units))
	for i := range order {
		order[i] = i
	}

	slices.SortStableFunc(order, func(a, b int) int {
		return cmp.Compare(len(units[b].partitions), len(units[a].partitions))
	})

	return order
}

// sampleFromData picks segments straight out of the data directories of a
// stream, which is what is left when its manifests cannot be used.
//
// The partitions are picked first, out of a listing of their names, and only
// the ones picked are listed. A partition holding more segments than a listing
// is allowed to scan is sampled from the ones it scanned. What a partition
// cannot give of its share is asked of the others in turn, so the unit gives
// less than quota only when it holds no more, or no more within the scan
// limit.
func (s *Streamer) sampleFromData(ctx context.Context, u *unit, quota int, seed uint64) ([]Segment, error) {
	partitions := slices.Clone(u.partitions)
	shuffle(partitions, substream(seed, 2))

	// asked is what every partition was asked for, and picked what it gave.
	asked := make([]int, len(partitions))
	picked := make([][]Segment, len(partitions))

	sampleOne := func(ctx context.Context, i int) error {
		segments, err := s.samplePartition(ctx, u, partitions[i], asked[i], substream(seedFor(seed, i), 3))
		if err != nil {
			return err
		}

		picked[i] = segments

		return nil
	}

	// Spreading the quota over as many partitions as it has segments to pick
	// keeps a sample from coming out of a single partition.
	first := min(len(partitions), max(quota, 1))

	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(s.options.concurrency)

	remaining := quota

	for i := range first {
		asked[i] = share(remaining, first-i)
		remaining -= asked[i]

		if asked[i] == 0 {
			continue
		}

		g.Go(func() error { return sampleOne(gctx, i) })
	}

	if err := g.Wait(); err != nil {
		return nil, err
	}

	short := quota
	for i := range picked {
		short -= len(picked[i])
	}

	// A partition that gave all it was asked for, or was asked for nothing,
	// may hold more; it is sampled again for a larger share, which keeps its
	// sample uniform. One that gave less holds no more.
	for i := range partitions {
		if short <= 0 {
			break
		}

		gave := len(picked[i])
		if gave < asked[i] {
			continue
		}

		asked[i] = gave + short

		if err := sampleOne(ctx, i); err != nil {
			return nil, err
		}

		short -= len(picked[i]) - gave
	}

	return slices.Concat(picked...), nil
}

// samplePartition picks quota segments out of the listing of one partition.
func (s *Streamer) samplePartition(ctx context.Context, u *unit, partition string, quota int, rnd *rand.Rand,
) ([]Segment, error) {
	dir := u.partition(partition)
	picked := newReservoir[file](quota, rnd)
	scanned := 0

	err := s.store.listFiles(ctx, dir, true, func(f file) error {
		if !isSegment(f.Path) {
			return nil
		}

		picked.offer(f)

		scanned++
		if scanned >= s.options.scanLimit {
			return errStopListing
		}

		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("list segments of %s: %w", dir, err)
	}

	segments := make([]Segment, 0, len(picked.result()))

	for _, f := range picked.result() {
		segments = append(segments, Segment{
			Namespace: u.namespace,
			Stream:    u.stream,
			Path:      f.Path,
			Size:      f.Size,
		})
	}

	return segments, nil
}

// seedFor is the seed the nth piece of work of a run draws from. Deriving one
// per piece of work is what makes a seeded run repeatable: a sample then
// depends on the seed alone, and not on the order in which concurrent listings
// happen to finish.
func seedFor(seed uint64, n int) uint64 {
	return seed ^ (uint64(n)+1)*goldenRatio
}

// unitSample keeps the segments of the lowest priority that the manifests of
// one unit record, out of all of them, as they are walked.
//
// The priority of a segment is a hash of the seed of the run and of its path,
// so the segments kept are a uniform sample of all of them, whatever the order
// in which the manifests are read, and the same sample for the same seed. A
// unit keeps at most n segments, what the whole sample may ask of it, so it
// costs n segments of memory however many its manifests record.
type unitSample struct {
	// bound is the priority of the segment kept that a segment has to be
	// below to be kept, once n of them are, read without taking mu.
	bound atomic.Uint64
	// manifests counts the manifests of the unit listed.
	manifests atomic.Int64

	mu     sync.Mutex
	picked sampleHeap
	// kept are the paths of the segments picked, so that a segment two
	// manifests record takes one place of the sample.
	kept map[string]struct{}
	n    int
	seed uint64
}

// sampled is one segment a unitSample keeps.
type sampled struct {
	// header is what the manifest the segment is recorded by says about
	// itself, which is all of it once the manifest has been walked.
	header   *manifestHeader
	recorded manifestSegment
	seg      Segment
	priority uint64
}

// newUnitSamples creates the samples of units units, each keeping up to n
// segments, prioritized by seed.
func newUnitSamples(units, n int, seed uint64) []*unitSample {
	samples := make([]*unitSample, units)
	for i := range samples {
		samples[i] = &unitSample{n: n, seed: seed, kept: make(map[string]struct{}, n)}
		samples[i].bound.Store(math.MaxUint64)
	}

	return samples
}

// listed counts one manifest of the unit listed. A nil sample counts nothing.
func (us *unitSample) listed() {
	if us == nil {
		return
	}

	us.manifests.Add(1)
}

// offer submits one segment a manifest records, walked out of a manifest that
// says header about itself. A nil sample keeps nothing.
func (us *unitSample) offer(header *manifestHeader, recorded manifestSegment, seg *Segment, round Round) {
	if us == nil {
		return
	}

	priority := segmentPriority(us.seed, seg.Path)

	// Most segments of a large unit are above what is kept, and are turned
	// down without waiting for the other manifests being walked.
	if priority > us.bound.Load() {
		return
	}

	v := sampled{header: header, recorded: recorded, seg: *seg, priority: priority}
	v.seg.Round = round

	us.mu.Lock()
	defer us.mu.Unlock()

	if _, ok := us.kept[v.seg.Path]; ok {
		return
	}

	switch {
	case len(us.picked) < us.n:
		heap.Push(&us.picked, v)
	case v.before(&us.picked[0]):
		delete(us.kept, us.picked[0].seg.Path)

		us.picked[0] = v
		heap.Fix(&us.picked, 0)
	default:
		return
	}

	us.kept[v.seg.Path] = struct{}{}

	if len(us.picked) == us.n {
		us.bound.Store(us.picked[0].priority)
	}
}

// len is the number of segments the sample keeps. It is read once every
// manifest has been walked.
func (us *unitSample) len() int {
	us.mu.Lock()
	defer us.mu.Unlock()

	return len(us.picked)
}

// lowest returns the q segments of the lowest priority the sample keeps, which
// are a uniform sample of q of the segments of the unit, described by all of
// what their manifests say. It is called once every manifest has been walked.
func (us *unitSample) lowest(u *unit, q int) []Segment {
	us.mu.Lock()
	defer us.mu.Unlock()

	kept := make([]sampled, len(us.picked))
	copy(kept, us.picked)
	slices.SortFunc(kept, func(a, b sampled) int {
		return a.compare(&b)
	})

	segments := make([]Segment, 0, min(q, len(kept)))

	for i := range kept[:min(q, len(kept))] {
		segments = append(segments, kept[i].describe(u))
	}

	return segments
}

// describe is the segment as all of what its manifest says describes it. A
// manifest whose header, read whole, no longer locates the segment the walk
// found leaves it as the walk found it.
func (v *sampled) describe(u *unit) Segment {
	seg, err := u.segmentOfRecord(file{Path: v.seg.Manifest}, *v.header, v.recorded)
	if err != nil {
		return v.seg
	}

	seg.Round = v.seg.Round

	return seg
}

// compare orders two segments by priority, and by path between two of the
// same priority, so the order does not depend on the order they were met in.
func (v *sampled) compare(other *sampled) int {
	return cmp.Or(cmp.Compare(v.priority, other.priority), cmp.Compare(v.seg.Path, other.seg.Path))
}

// before reports whether v goes before other.
func (v *sampled) before(other *sampled) bool {
	return v.compare(other) < 0
}

// sampleHeap is a max-heap of segments by priority: the one at its top is the
// first to give way to a segment of a lower priority.
type sampleHeap []sampled

func (h sampleHeap) Len() int           { return len(h) }
func (h sampleHeap) Less(i, j int) bool { return h[j].before(&h[i]) }
func (h sampleHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }

// Push implements heap.Interface.
func (h *sampleHeap) Push(x any) {
	//nolint:forcetypeassert // heap only pushes what offer hands it.
	*h = append(*h, x.(sampled))
}

// Pop implements heap.Interface.
func (h *sampleHeap) Pop() any {
	old := *h
	v := old[len(old)-1]
	*h = old[:len(old)-1]

	return v
}

// FNV-1a constants, which segmentPriority hashes a path with.
const (
	fnvOffset = 0xCBF2_9CE4_8422_2325
	fnvPrime  = 0x0000_0100_0000_01B3
)

// segmentPriority is the priority of the segment at segmentPath in a run
// sampling with seed: a 64-bit hash of both, uniform over the segments, and
// the same for the same seed and path in every run and process.
func segmentPriority(seed uint64, segmentPath string) uint64 {
	h := uint64(fnvOffset)
	for i := range len(segmentPath) {
		h ^= uint64(segmentPath[i])
		h *= fnvPrime
	}

	key := mix64(seed ^ goldenRatio)

	return mix64(mix64(h^key) + key)
}

// mix64 is the finalizer of SplitMix64, which spreads every bit of x over all
// the bits of the result.
func mix64(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xBF58_476D_1CE4_E5B9
	x ^= x >> 27
	x *= 0x94D0_49BB_1331_11EB
	x ^= x >> 31

	return x
}

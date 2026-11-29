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

// Round is the scan round of the query stream that wrote a segment.
//
// The server scans every partition twice. The base round reads every record of
// the partition once. The incremental round is a second full scan that keeps
// the records updated at or after the backup start less the cluster clock skew,
// so a record written shortly before or while the backup ran is saved by both
// rounds. A restore keeps one copy of each record; the rounds are told apart
// only to explain why a backup holds more records than its namespace did.
type Round int

const (
	// RoundUnknown is the round of a segment whose round cannot be told: a
	// change stream segment, a segment no manifest names, or one whose manifest
	// does not record the counts the rounds are told apart by, or contradicts
	// them.
	RoundUnknown Round = iota
	// RoundBase is the base round of the query stream.
	RoundBase
	// RoundIncremental is the incremental round of the query stream.
	RoundIncremental
)

// String returns the name of the round.
func (r Round) String() string {
	switch r {
	case RoundBase:
		return "base"
	case RoundIncremental:
		return "incremental"
	default:
		return "unknown"
	}
}

// maxHeldSegments bounds the segments a roundSplitter holds back while it cannot
// yet tell which round they belong to. A manifest of a busy partition records
// many segments, and holding all of them would cost what the streaming avoids.
const maxHeldSegments = 4096

// roundedSegment is a segment a manifest records, with the round it was found
// to belong to.
type roundedSegment struct {
	seg   manifestSegment
	round Round
}

// heldSegment is a segment a roundSplitter holds back, with its record count.
type heldSegment[T any] struct {
	v       T
	records int64
}

// roundSplitter tells the rounds of the segments of one query stream manifest
// apart while the manifest is walked.
//
// A manifest records its count of incremental round records, num_incr_records,
// before its segments, and lists the segments in the order they were written:
// the base round first, then the incremental round. The incremental round is
// therefore the tail of the list whose records add up to that count. A segment
// is passed on as soon as it is known not to be in that tail, and the tail is
// held back until the manifest ends. If the tail does not add up to the count
// exactly, the manifest does not hold what it says, and the held segments are
// passed on with their round unknown.
//
// The count of base round records is not used: a manifest written by a new
// owner of the partition counts the base records of the owners before it too.
//
// Every segment pushed is passed to emit exactly once, held ones by finish.
type roundSplitter[T any] struct {
	emit        func(T, Round) error
	held        []heldSegment[T]
	heldRecords int64
	incr        int64
	// dropped is the number of records of the segments passed on with their
	// round unknown because too many were held. Some of them may be in the
	// tail, so the held segments are only known to be in it when the count
	// falls between what is held and what is held and dropped together.
	dropped int64
	// broken is set once the rounds of the manifest cannot be told apart, and
	// every segment from then on is passed on with its round unknown.
	broken bool
}

// newRoundSplitter creates a splitter for a manifest recording incr incremental
// round records, nil when it records no such count.
func newRoundSplitter[T any](incr *int64, emit func(T, Round) error) *roundSplitter[T] {
	s := &roundSplitter[T]{emit: emit}

	if incr == nil || *incr < 0 {
		s.broken = true
	} else {
		s.incr = *incr
	}

	return s
}

// push takes the next segment of the manifest, holding a record count of
// records.
func (s *roundSplitter[T]) push(v T, records int64) error {
	if s.broken {
		return s.emit(v, RoundUnknown)
	}

	// A segment always holds a record, so a manifest recording none for one
	// records nothing the rounds can be told apart by.
	if records <= 0 {
		s.broken = true

		if err := s.flush(RoundUnknown); err != nil {
			return err
		}

		return s.emit(v, RoundUnknown)
	}

	s.held = append(s.held, heldSegment[T]{v: v, records: records})
	s.heldRecords += records

	// The first held segment is wholly in the base round once the segments
	// after it hold at least as many records as the incremental round does.
	// Until then it may be the segment the rounds meet in, which a manifest
	// that holds what it says never has.
	for len(s.held) > 0 && s.heldRecords-s.held[0].records >= s.incr {
		// The dropped segments came before this one, so they were not in the
		// tail either.
		s.dropped = 0

		if err := s.pop(RoundBase); err != nil {
			return err
		}
	}

	if len(s.held) > maxHeldSegments {
		s.dropped += s.held[0].records

		return s.pop(RoundUnknown)
	}

	return nil
}

// finish passes on the held segments. complete tells that the whole manifest
// was walked; the held segments of a manifest that broke off halfway are not
// known to be its tail.
func (s *roundSplitter[T]) finish(complete bool) error {
	// Every held segment is followed by fewer records than the count, so none
	// of them is the one the rounds meet in, as long as the count does not
	// exceed what the tail can hold. Nothing dropped, that is the count exactly.
	round := RoundUnknown
	if complete && !s.broken && s.heldRecords <= s.incr && s.incr <= s.heldRecords+s.dropped {
		round = RoundIncremental
	}

	return s.flush(round)
}

// pop passes on the first held segment.
func (s *roundSplitter[T]) pop(round Round) error {
	first := s.held[0]

	// The slot is cleared, so a segment passed on is not kept alive by the
	// array behind the slice.
	s.held[0] = heldSegment[T]{}
	s.held = s.held[1:]
	s.heldRecords -= first.records

	return s.emit(first.v, round)
}

// flush passes on every held segment.
func (s *roundSplitter[T]) flush(round Round) error {
	for len(s.held) > 0 {
		if err := s.pop(round); err != nil {
			return err
		}
	}

	return nil
}

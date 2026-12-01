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
)

// manifestVisit is handed every segment walkManifest meets: the entry as the
// manifest records it, the segment it describes, and the round of the query
// stream it belongs to, RoundUnknown for any other stream.
type manifestVisit func(recorded manifestSegment, seg Segment, round Round) error

// walkedSegment is a segment walkManifest holds back to tell its round.
type walkedSegment struct {
	recorded manifestSegment
	seg      Segment
}

// walkManifest downloads one manifest of u and hands every segment it records
// to visit, as the manifest is walked. It is the one place a manifest is read,
// so every run holds it to the same rules: every entry is held to what a
// restore holds it to, and the query stream segments are told the round they
// belong to. The name of the manifest is the caller's to check.
//
// The segments are handed over as the manifest is walked, so a manifest
// recording a million of them costs at most maxHeldSegments of them in memory,
// the ones held back to tell the rounds apart. A segment is described by what
// the manifest said about itself before it, which is all of it for a manifest
// written the way the server writes one. The segments held back are handed
// over whatever became of the manifest, as every segment met before a failure
// is.
//
// It returns what the manifest says about itself, as the whole of it says it,
// and the number of segments it handed over.
func (s *Streamer) walkManifest(ctx context.Context, u *unit, m file, visit manifestVisit,
) (header manifestHeader, segments int64, err error) {
	body, err := s.store.open(ctx, m.Path)
	if err != nil {
		return manifestHeader{}, 0, err
	}
	defer body.Close()

	header = manifestHeader{Namespace: u.namespace}

	var splitter *roundSplitter[walkedSegment]

	emit := func(w walkedSegment, round Round) error {
		return visit(w.recorded, w.seg, round)
	}

	err = decodeManifest(body, &header, func(recorded manifestSegment) error {
		seg, err := u.segmentOfRecord(m, header, recorded)
		if err != nil {
			return err
		}

		segments++

		if u.stream != QueryStream {
			return visit(recorded, seg, RoundUnknown)
		}

		// A manifest records its counts before its segments, so they are
		// known by the time the first segment is met.
		if splitter == nil {
			splitter = newRoundSplitter(header.IncrRecords, emit)
		}

		return splitter.push(walkedSegment{recorded: recorded, seg: seg}, recorded.RecordCount)
	})

	if splitter != nil {
		if ferr := splitter.finish(err == nil); ferr != nil && err == nil {
			err = ferr
		}
	}

	return header, segments, err
}

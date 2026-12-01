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
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/aerospike/backup-go/pkg/server/segvalidator/models"
	"github.com/aerospike/backup-go/pkg/server/segvalidator/segment"
	"github.com/aerospike/backup-go/pkg/server/segvalidator/streamers"
)

// collector gathers the outcome of every check. It is safe for concurrent use.
// It keeps counts only: every issue it is told of is written out as it comes,
// so a backup that is broken from end to end cannot exhaust memory through its
// own report.
type collector struct {
	issues *issueWriter

	mu sync.Mutex
	// changeManifests counts, per change stream manifest, the records parsed
	// out of its segments, guarded by mu. It is nil unless a run parses every
	// segment, which is the only run its counts add up in. It holds one entry
	// per node a restore reads the change stream of.
	changeManifests map[string]*changeManifestCount

	checkedSegments  atomic.Int64
	skippedSegments  atomic.Int64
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

// newCollector creates a collector writing the issues it is told of to issues.
func newCollector(issues *issueWriter) *collector {
	return &collector{issues: issues}
}

// changeManifestCount is what the segments of one change stream manifest
// parsed to, and what the manifest records of them.
type changeManifestCount struct {
	namespace string
	// read tells that the streamer read the manifest whole, and recorded and
	// segments are what it records: the number of records of its segments,
	// nil when it records none, and the number of its segments.
	read     bool
	recorded *int64
	segments int64
	// parsed is the number of records parsed out of its segments, and checked
	// the number of its segments checked.
	parsed  int64
	checked int64
	// failed tells that a segment of it failed, which leaves parsed short.
	failed bool
}

// handledSegments is the number of segments the run is done with, checked or
// skipped.
func (c *collector) handledSegments() int64 {
	return c.checkedSegments.Load() + c.skippedSegments.Load()
}

// addSkipped records a segment the run did not check.
func (c *collector) addSkipped(seg *streamers.Segment) {
	c.skippedSegments.Add(1)

	if seg.Unrecorded {
		c.unrecordedCount.Add(1)
	}
}

// changeCount returns the count of a change stream manifest. The caller holds
// mu, and changeManifests is set.
func (c *collector) changeCount(namespace, manifestPath string) *changeManifestCount {
	count, ok := c.changeManifests[manifestPath]
	if !ok {
		count = &changeManifestCount{namespace: namespace}
		c.changeManifests[manifestPath] = count
	}

	return count
}

// addChangeRecords counts the records parsed out of one change stream segment
// under the manifest that named it, when the run compares them with what the
// manifest records.
func (c *collector) addChangeRecords(seg *streamers.Segment, records int64, err error) {
	if seg.Stream != streamers.ChangeStream || seg.Manifest == "" {
		return
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	if c.changeManifests == nil {
		return
	}

	count := c.changeCount(seg.Namespace, seg.Manifest)
	count.parsed += records
	count.checked++
	count.failed = count.failed || err != nil
}

// addChangeManifest records what a change stream manifest the streamer read
// whole records, and is the Handlers.ChangeManifest of the run.
func (c *collector) addChangeManifest(manifest *streamers.ChangeManifest) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.changeManifests == nil {
		return nil
	}

	count := c.changeCount(manifest.Namespace, manifest.Path)
	count.read = true
	count.recorded = manifest.Records
	count.segments = manifest.Segments

	return nil
}

// addStreamerIssue writes a manifest issue the streamer met, and is the
// Handlers.Issue of the run. The streamer counts its issues itself.
func (c *collector) addStreamerIssue(issue *streamers.ManifestIssue) error {
	return c.issues.write(manifestIssue(issue.Stream, issue.Namespace, issue.Path, issue.Err))
}

// addCommit writes the commit record of the backup as an issue when a restore
// would refuse to start from it, as soon as the streamer read it, and is the
// Handlers.Commit of the run.
func (c *collector) addCommit(commit *streamers.CommitRecord) error {
	// A backup is validated for the restore the record itself calls for.
	refusal := commit.Refusal(!commit.Fuzzy())
	if refusal == nil {
		return nil
	}

	return c.issues.write(commitIssue(commit, refusal))
}

// checkChangeManifests reports every change stream manifest whose segments
// parsed to a different number of records than it records. Only a manifest the
// streamer read whole, that records a count, and whose every segment was
// checked and parsed is compared: a failed segment is reported already, and
// the segments of a manifest not read whole are not all known.
func (c *collector) checkChangeManifests() error {
	c.mu.Lock()
	counts := c.changeManifests
	c.changeManifests = nil
	c.mu.Unlock()

	for manifestPath, count := range counts {
		if !count.read || count.recorded == nil || count.failed || count.checked != count.segments ||
			count.parsed == *count.recorded {
			continue
		}

		c.manifestProblems.Add(1)

		err := fmt.Errorf("%w: recorded %d, parsed %d", ErrRecordCountMismatch, *count.recorded, count.parsed)

		issue := manifestIssue(streamers.ChangeStream, count.namespace, manifestPath, err)
		if werr := c.issues.write(issue); werr != nil {
			return werr
		}
	}

	return nil
}

// addSegment records the outcome of checking one segment, and returns the
// error of writing its issue out.
func (c *collector) addSegment(seg *streamers.Segment, stats segment.Stats, err error) error {
	c.checkedSegments.Add(1)
	c.records.Add(int64(stats.RecordCount))

	c.addRecords(seg, int64(stats.RecordCount))

	c.parsedBytes.Add(int64(stats.ByteCount))

	if seg.Manifest != "" {
		c.recordedSegments.Add(1)
	}

	if seg.Unrecorded {
		c.unrecordedRecs.Add(int64(stats.RecordCount))
		c.unrecordedCount.Add(1)
	}

	if err == nil {
		return nil
	}

	c.invalidSegments.Add(1)

	// A segment a manifest named that the storage does not hold, or does not
	// hold as recorded, is a problem of the manifest too.
	if seg.Manifest != "" && isManifestFailure(err) {
		if errors.Is(err, streamers.ErrSegmentMissing) {
			c.missingSegments.Add(1)
		}

		c.manifestProblems.Add(1)
	}

	return c.issues.write(segmentIssue(seg, err))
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

// report turns what was collected, together with what the streamer saw on its
// way, into a report.
func (c *collector) report(backupID string, streamed *streamers.Stats) *models.ValidationReport {
	checked := c.checkedSegments.Load()
	invalid := c.invalidSegments.Load()

	return &models.ValidationReport{
		BackupID:        backupID,
		Issues:          c.issues.count(),
		TotalSegments:   totalSegments(streamed),
		CheckedSegments: checked,
		ValidSegments:   checked - invalid,
		InvalidSegments: invalid,
		SkippedSegments: c.skippedSegments.Load(),
		ManifestRecords: manifestRecords(streamed),
		TotalRecords:    c.records.Load(),
		TotalBytes:      c.parsedBytes.Load(),

		BaseRoundRecords:        c.baseRecords.Load(),
		IncrementalRoundRecords: c.incrRecords.Load(),
		UnclassifiedRecords:     c.unclassified.Load(),
		ChangeStreamRecords:     c.changeRecords.Load(),

		Commit:          commitReport(streamed),
		EmptyNamespaces: streamed.EmptyNamespaces,
		Manifests: models.ManifestReport{
			Total:             streamed.ManifestsFound,
			Checked:           streamed.ManifestsRead,
			Superseded:        streamed.ManifestsSuperseded,
			CheckedSegments:   c.recordedSegments.Load(),
			MissingSegments:   c.missingSegments.Load(),
			Unrecorded:        c.unrecordedCount.Load(),
			UnrecordedRecords: c.unrecordedRecs.Load(),

			// A manifest issue the streamer met is a problem of the backup
			// like any other, and it is the streamer that counted it.
			Problems: c.manifestProblems.Load() + streamed.ManifestIssues,
		},
	}
}

// manifestRecords is the number of records the manifests of the backup record,
// as the streamer counted them.
func manifestRecords(streamed *streamers.Stats) models.ManifestRecordCounts {
	recorded := streamed.ManifestRecords

	return models.ManifestRecordCounts{
		Total:            recorded.Total(),
		BaseRound:        recorded.BaseRound,
		IncrementalRound: recorded.IncrementalRound,
		Unclassified:     recorded.Unclassified,
		ChangeStream:     recorded.ChangeStream,
		Partial:          streamed.ManifestRecordsPartial,
	}
}

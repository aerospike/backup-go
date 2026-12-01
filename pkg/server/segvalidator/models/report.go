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

package models

// UnknownTotalSegments is the TotalSegments of a run that could not count the
// segments the backup holds.
const UnknownTotalSegments = -1

// ValidationReport is the outcome of a validation run. The segments it checked
// were downloaded and compared against the size and the checksum their manifest
// records, and, when SegmentsParsed is set, parsed record by record too. The
// manifests it checked were compared against the storage, so a report without
// issues says both that the data reads back as it was written and that the
// backup is not missing pieces it claims to have.
//
// The report holds counts only. Every issue a restore would trip over is
// written to the writer the validator was given, as it is found, one Issue per
// line, and Issues counts them: a run that found nothing wrong writes nothing.
type ValidationReport struct {
	// BackupID identifies the validated backup.
	BackupID string
	// SegmentsParsed tells that the segments were parsed record by record,
	// which SegValidator does only when asked to with WithParseSegments. The
	// record counts read out of segments, TotalRecords and the ones it adds up,
	// and TotalBytes are zero when it is not set: ManifestRecords is then the
	// only count of records.
	SegmentsParsed bool
	// Issues is the number of issues written to the writer of the validator.
	Issues int64
	// Manifests is what comparing manifests against the storage found.
	Manifests ManifestReport
	// Commit is what the commit record of the backup says, and whether a
	// restore would start from it.
	Commit CommitReport
	// EmptyNamespaces are the namespaces a restore finds no query stream
	// manifest for. A restore takes that for wrong coordinates and fails,
	// unless the backup is an incremental one restored as part of a
	// backup-ids list, so for any other backup each of them is also a
	// manifest problem. A sampled run determines them too.
	EmptyNamespaces []string
	// TotalSegments is the number of segments the data directories of the
	// streams a restore reads hold, counted alongside the check, or
	// UnknownTotalSegments when the count failed or the streamer did not
	// count. A run checks segments the manifests record, so it checks
	// segments this does not count when the storage lost some of them:
	// Manifests.MissingSegments of them.
	TotalSegments int64
	// CheckedSegments is the number of segments actually checked.
	CheckedSegments int64
	// ValidSegments is the number of segments checked without any error.
	ValidSegments int64
	// InvalidSegments is the number of segments that failed a check.
	InvalidSegments int64
	// SkippedSegments is the number of segments named but not checked: the
	// segments no manifest names, which a run that does not parse segments
	// has nothing to check against. They are the segments of a stream whose
	// manifests could not be used, and the unrecorded ones, which
	// Manifests.Unrecorded counts too. It is zero when SegmentsParsed is set.
	SkippedSegments int64
	// ManifestRecords is the number of records the manifests a restore reads
	// record, counted from the manifests alone, without reading a segment.
	// Every run reads every such manifest to count them, a sampled run
	// included, so it describes the whole backup whatever part of it was
	// checked.
	ManifestRecords ManifestRecordCounts
	// TotalRecords is the number of records read across all checked segments,
	// zero unless SegmentsParsed is set.
	// It is the sum of BaseRoundRecords, IncrementalRoundRecords,
	// UnclassifiedRecords and ChangeStreamRecords, and it is not the number of
	// records the namespace held: the incremental round and the change stream
	// save again records the base round saved, and a restore keeps one copy of
	// each.
	TotalRecords int64
	// BaseRoundRecords is the number of records read from checked segments of
	// the base round of the query stream, which reads every record of the
	// namespace once. It is close to the number of records the namespace held
	// when the backup started, and exact when no write overlapped the backup.
	BaseRoundRecords int64
	// IncrementalRoundRecords is the number of records read from checked
	// segments of the incremental round of the query stream, a second scan
	// keeping the records updated at or after the backup start less the
	// cluster clock skew. A record written shortly before or while the backup
	// ran is in both rounds, so these records may duplicate base round ones.
	IncrementalRoundRecords int64
	// UnclassifiedRecords is the number of records read from checked query
	// stream segments whose round cannot be told: segments no manifest names,
	// and segments of a manifest that does not record the count of its
	// incremental round, or whose segments do not add up to it.
	UnclassifiedRecords int64
	// ChangeStreamRecords is the number of records read from checked change
	// stream segments, the writes recorded while the backup was running. They
	// may duplicate query stream records. It is zero for a backup validated for
	// a fuzzy restore, which never reads the change stream:
	// Commit.ChangeStreamSkipped tells that case apart from a change stream
	// that holds no records.
	ChangeStreamRecords int64
	// TotalBytes is the number of record bytes parsed, segment frames excluded,
	// zero unless SegmentsParsed is set.
	TotalBytes int64
}

// ManifestRecordCounts is the number of records the manifests of a backup
// record, by the stream and the round that wrote them. Like the counts read out
// of segments, it is not the number of records the namespace held: the
// incremental round and the change stream save again records the base round
// saved, and a restore keeps one copy of each.
type ManifestRecordCounts struct {
	// Total is the sum of BaseRound, IncrementalRound, Unclassified and
	// ChangeStream.
	Total int64
	// BaseRound is the record_count of the query stream segments of the base
	// round.
	BaseRound int64
	// IncrementalRound is the record_count of the query stream segments of the
	// incremental round.
	IncrementalRound int64
	// Unclassified is the record_count of the query stream segments of a
	// manifest that does not record the count of its incremental round, or
	// whose segments do not add up to it.
	Unclassified int64
	// ChangeStream is the num_records of the change stream manifest of every
	// node a restore reads. It is zero for a backup validated for a fuzzy
	// restore, which never reads the change stream.
	ChangeStream int64
	// Partial tells that the counts are short of what the backup holds: a
	// manifest a restore reads is broken, or records no count, or one no
	// segment can hold, or the segments of a stream are found in its data
	// directories while no manifest records any of them. A storage failing to
	// serve the manifests fails the run instead.
	Partial bool
}

// Failed reports whether the run found anything wrong with the backup.
func (r *ValidationReport) Failed() bool {
	return r.InvalidSegments > 0 || r.Manifests.Problems > 0 || r.Commit.Refusal != nil
}

// ManifestReport is what checking manifests against the storage found. A
// manifest lists the segments a partition wrote and how big they are, so it is
// the only thing that can tell whether a segment is missing rather than merely
// unreadable. Every run lists and reads every manifest a restore reads, a
// sampled run to count their records, so Total, Checked, Superseded and the
// issues of the manifests themselves cover the whole backup whatever part of
// its segments was checked. CheckedSegments, MissingSegments, Unrecorded and
// UnrecordedRecords, and the issues of the segments, cover the segments the run
// checked or skipped, which in a sampled run are the sample.
type ManifestReport struct {
	// Total is the number of manifests listed.
	Total int64
	// Checked is the number of manifests read whole.
	Checked int64
	// CheckedSegments is the number of checked segments a manifest named,
	// which are the ones whose size could be compared against a record of it.
	CheckedSegments int64
	// MissingSegments is the number of recorded segments the storage does not
	// hold at all.
	MissingSegments int64
	// Superseded is the number of change stream manifests that were not read,
	// because a newer manifest of the same node replaced them and a restore
	// reads that one alone. What they recorded is reported as unrecorded.
	Superseded int64
	// Unrecorded is the number of segments the storage holds that no manifest
	// names. Nothing recorded what they should be: they are either leftovers of
	// an interrupted flush or the sign of a manifest that never made it. They
	// are checked only when the segments are parsed, and are otherwise counted
	// in ValidationReport.SkippedSegments too. They are reported rather than
	// counted as problems, because a backup can hold them and still restore.
	Unrecorded int64
	// UnrecordedRecords is the number of records read from the unrecorded
	// segments, zero unless the segments are parsed. A restore does not apply
	// them, yet they are counted in TotalRecords like any other, in
	// UnclassifiedRecords for the query stream and in ChangeStreamRecords for
	// the change stream, so this is how many of the records read a restore
	// leaves out.
	UnrecordedRecords int64
	// Problems is the total number of things wrong with the manifests:
	// unreadable manifests, missing segments, segments that do not match what
	// their manifest records, manifests whose segments do not add up to what
	// they record, and issues of a stream as a whole, such as a namespace
	// without query stream manifests, a partition with more manifests or a
	// change stream of more nodes than the server restores.
	Problems int64
}

// CommitReport is what the commit record of a backup, its metadata.json, says.
// A restore reads it before anything else and refuses to start unless it says
// the backup completed, so a backup whose segments are all sound is still one
// that cannot be restored when Refusal is set.
//
// Which restore a backup is validated for is decided by the record itself: a
// backup that achieved fuzzy consistency is validated the way a fuzzy restore
// reads it, from its query stream alone, and any other backup the way a strict
// restore reads it, change stream included.
type CommitReport struct {
	// Refusal is why a restore of the backup would refuse to start, or nil
	// when it would start.
	Refusal error
	// Path locates the commit record.
	Path string
	// State is what reading the record established: present, absent or
	// corrupt. It is empty when the record was not read.
	State string
	// Status is the status the record gives the backup: complete, aborted,
	// empty for a record written before the field, or "?" when present but
	// unreadable.
	Status string
	// BackupPolicy is the consistency the backup was asked for: strict,
	// best-effort or fuzzy.
	BackupPolicy string
	// AchievedConsistency is the consistency the backup achieved: strict or
	// fuzzy, empty for a record written before the field, or "?" when present
	// but unreadable.
	AchievedConsistency string
	// FallbackReason is why a best-effort backup fell back to fuzzy.
	FallbackReason string
	// Namespace is the namespace the backup was taken of.
	Namespace string
	// BackupType is full or incremental, or empty when the record does not
	// say or its modification time bounds contradict what it says.
	BackupType string
	// Strict tells that the backup was validated for a strict restore, which
	// reads its change stream. Otherwise it was validated for a fuzzy one.
	Strict bool
	// ChangeStreamSkipped tells that the change stream of the backup was not
	// validated, because a restore of a fuzzy backup never reads it.
	ChangeStreamSkipped bool
}

// ValidationProgress is how far a validation run is, as SegValidator.Progress
// reports it while the run goes on.
//
// A run does two things at the same time: it checks segments, and it counts
// the segments the backup holds by listing its data directories. Both have a
// percentage, and Pct, the smaller of them, is the progress of the run, which
// reaches 100 only once the run is over.
type ValidationProgress struct {
	// CheckedSegments is the number of segments checked so far.
	CheckedSegments int64
	// SkippedSegments is the number of segments skipped so far, see
	// ValidationReport.SkippedSegments. A run is done with them as with the
	// checked ones.
	SkippedSegments int64
	// SegmentsToCheck is the number of segments the run is going to check, or
	// zero while it is not known. It is exact once every segment is named.
	// Until then a sampled run takes it from its sample size, and a run over
	// every segment from the count, or from the estimate of the count while it
	// goes on or when it failed, which SegmentsToCheckEstimated tells.
	SegmentsToCheck int64
	// SegmentsToCheckEstimated tells that SegmentsToCheck, and so CheckedPct,
	// is an estimate.
	SegmentsToCheckEstimated bool
	// CheckedPct is CheckedSegments and SkippedSegments together as a
	// percentage of SegmentsToCheck, from 0 to 100. It is zero while
	// SegmentsToCheck is not known.
	CheckedPct float64
	// SegmentsCounted is the number of segments the backup holds counted so
	// far. It is the total once CountDone is set, unless the count failed.
	SegmentsCounted int64
	// DirectoriesToCount is the number of data directories the count lists,
	// or zero until the shape of the backup is known.
	DirectoriesToCount int64
	// DirectoriesCounted is the number of them listed so far.
	DirectoriesCounted int64
	// CountedPct is DirectoriesCounted as a percentage of DirectoriesToCount,
	// from 0 to 100, and 100 once CountDone is set. Directories differ in
	// size, so it may advance unevenly.
	CountedPct float64
	// CountDone tells that the count is over. A count that failed is over too:
	// the report then gives TotalSegments as UnknownTotalSegments.
	CountDone bool
	// Pct is the progress of the run, from 0 to 100: the smaller of
	// CheckedPct and CountedPct, held below 100 until the run is over, as it
	// may still read manifests or write issues once both are.
	Pct float64
}

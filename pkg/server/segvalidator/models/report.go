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

// UnknownRecordIndex marks an issue that does not point at a single record.
const UnknownRecordIndex = -1

// UnknownTotalSegments is the TotalSegments of a run that could not count the
// segments the backup holds.
const UnknownTotalSegments = -1

// ValidationReport is the outcome of a validation run. The segments it checked
// were parsed record by record, and the manifests it checked were compared
// against the storage, so a report without issues says both that the data reads
// back and that the backup is not missing pieces it claims to have.
type ValidationReport struct {
	// BackupID identifies the validated backup.
	BackupID string
	// Issues describes the segments that failed to parse. A run over a backup
	// that is broken from end to end would produce one issue per segment, so
	// the list is capped: InvalidSegments, not its length, is the number of
	// failures.
	Issues []ValidationIssue
	// Manifests is what comparing manifests against the storage found.
	Manifests ManifestReport
	// Commit is what the commit record of the backup says, and whether a
	// restore would start from it.
	Commit CommitReport
	// EmptyNamespaces are the namespaces a restore finds no query stream
	// manifest for. A restore takes that for wrong coordinates and fails,
	// unless the backup is an incremental one restored as part of a
	// backup-ids list, so for any other backup each of them is also a
	// manifest problem. Only a run over every segment determines them.
	EmptyNamespaces []string
	// TotalSegments is the number of segments the data directories of the
	// streams a restore reads hold, counted alongside the check, or
	// UnknownTotalSegments when the count failed or the streamer did not
	// count. A run checks segments the manifests record, so it checks
	// segments this does not count when the storage lost some of them:
	// Manifests.MissingSegments of them.
	TotalSegments int64
	// CheckedSegments is the number of segments actually parsed.
	CheckedSegments int64
	// ValidSegments is the number of segments parsed without any error.
	ValidSegments int64
	// InvalidSegments is the number of segments that failed to parse.
	InvalidSegments int64
	// TotalRecords is the number of records read across all checked segments.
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
	// TotalBytes is the number of record bytes parsed, segment frames excluded.
	TotalBytes int64
}

// Failed reports whether the run found anything wrong with the backup.
func (r *ValidationReport) Failed() bool {
	return r.InvalidSegments > 0 || r.Manifests.Problems > 0 || r.Commit.Refusal != nil
}

// Truncated reports whether more segments failed than Issues describes.
func (r *ValidationReport) Truncated() bool {
	return r.InvalidSegments > int64(len(r.Issues))
}

// ValidationIssue describes a segment that failed validation, either because a
// record did not parse or because the segment could not be read at all.
type ValidationIssue struct {
	// Err is the reason the segment failed.
	Err error
	// Namespace is the namespace the segment belongs to.
	Namespace string
	// SegmentPath locates the segment in the storage it was read from.
	SegmentPath string
	// RecordIndex is the position of the offending record inside the segment,
	// or UnknownRecordIndex when the failure is not tied to a single record.
	RecordIndex int
	// Offset is the byte offset of the offending record inside the segment.
	Offset int
}

// ManifestReport is what checking manifests against the storage found. A
// manifest lists the segments a partition wrote and how big they are, so it is
// the only thing that can tell whether a segment is missing rather than merely
// unreadable. A sampled run draws its segments from the manifests and so checks
// them on the way; a run over every segment lists the data directories and does
// not read manifests at all.
type ManifestReport struct {
	// Issues describes the manifests that did not match the storage. Like the
	// segment issues it is capped, and Problems counts them all.
	Issues []ManifestIssue
	// Total is the number of manifests the run listed.
	Total int64
	// Checked is the number of manifests actually read.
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
	// Unrecorded is the number of checked segments that no manifest names.
	// They were read like the others, but nothing recorded what they should
	// be: they are either leftovers of an interrupted flush or the sign of a
	// manifest that never made it. They are reported rather than counted as
	// problems, because a backup can hold them and still restore.
	Unrecorded int64
	// UnrecordedRecords is the number of records read from the unrecorded
	// segments. A restore does not apply them, yet they are counted in
	// TotalRecords like any other, in UnclassifiedRecords for the query stream
	// and in ChangeStreamRecords for the change stream, so this is how many of
	// the records read a restore leaves out.
	UnrecordedRecords int64
	// UnrecordedExamples names some of them, capped like the issue lists.
	UnrecordedExamples []string
	// Problems is the total number of things wrong: unreadable manifests,
	// missing segments and segments whose size does not match the record.
	Problems int64
}

// Truncated reports whether more problems were found than Issues describes.
func (r *ManifestReport) Truncated() bool {
	return r.Problems > int64(len(r.Issues))
}

// ManifestIssue describes a mismatch between a manifest and the storage.
type ManifestIssue struct {
	// Err is what did not match.
	Err error
	// Namespace is the namespace the manifest belongs to.
	Namespace string
	// ManifestPath locates the manifest.
	ManifestPath string
	// SegmentPath locates the recorded segment that is missing or the wrong
	// size. It is empty when the manifest itself could not be read.
	SegmentPath string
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
	// State is what reading the record established: present, absent,
	// unreadable or corrupt. It is empty when the record was not read.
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
// percentage, and Pct, the smaller of them, is the progress of the run.
type ValidationProgress struct {
	// CheckedSegments is the number of segments checked so far.
	CheckedSegments int64
	// SegmentsToCheck is the number of segments the run is going to check, or
	// zero while it is not known. It is exact once every segment is named.
	// Until then a sampled run takes it from its sample size, and a run over
	// every segment from the count, or from the estimate of the count while it
	// goes on or when it failed, which SegmentsToCheckEstimated tells.
	SegmentsToCheck int64
	// SegmentsToCheckEstimated tells that SegmentsToCheck, and so CheckedPct,
	// is an estimate.
	SegmentsToCheckEstimated bool
	// CheckedPct is CheckedSegments as a percentage of SegmentsToCheck, from 0
	// to 100. It is zero while SegmentsToCheck is not known.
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
	// CheckedPct and CountedPct, since the run is over once both are.
	Pct float64
}

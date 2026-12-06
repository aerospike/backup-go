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

// IssueKind tells what an Issue is about.
type IssueKind string

const (
	// IssueKindSegment is an issue of one segment: one that is missing, that
	// is larger than a segment can be, that does not match what its manifest
	// records, or, when segments are parsed, that does not parse.
	IssueKindSegment IssueKind = "segment"
	// IssueKindManifest is an issue of a manifest as a whole: one a restore
	// cannot read, whose segments do not add up to what it records, or a
	// stream a restore cannot be made of.
	IssueKindManifest IssueKind = "manifest"
	// IssueKindCommit is an issue of the commit record, which stops a restore
	// from starting.
	IssueKindCommit IssueKind = "commit"
)

// Issue is one thing wrong with a backup that a restore of it trips over. A
// validator writes every issue it finds as one JSON object per line, as it
// finds it.
type Issue struct {
	// Kind is what the issue is about.
	Kind IssueKind `json:"kind"`
	// Stream is the stream of the backup the issue belongs to, query-stream
	// or change-stream, and empty for an issue of the commit record.
	Stream string `json:"stream,omitempty"`
	// Namespace is the namespace the issue belongs to.
	Namespace string `json:"namespace,omitempty"`
	// Manifest locates the manifest the issue is about, or the one that names
	// the segment it is about. For an issue of a stream as a whole, such as a
	// namespace without query stream manifests or a change stream of more
	// nodes than the server restores, it locates the directory of the stream
	// or of its manifests.
	Manifest string `json:"manifest,omitempty"`
	// Segment locates the segment the issue is about.
	Segment string `json:"segment,omitempty"`
	// CommitRecord locates the commit record the issue is about.
	CommitRecord string `json:"commitRecord,omitempty"`
	// RecordIndex is the position of the offending record inside the segment,
	// set only when the issue is about a single record.
	RecordIndex *int `json:"recordIndex,omitempty"`
	// Offset is the byte offset of the offending record inside the segment,
	// set together with RecordIndex.
	Offset *int `json:"offset,omitempty"`
	// Error describes what is wrong.
	Error string `json:"error"`
}

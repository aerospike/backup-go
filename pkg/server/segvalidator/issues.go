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
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/aerospike/backup-go/pkg/server/segvalidator/models"
	"github.com/aerospike/backup-go/pkg/server/segvalidator/segment"
	"github.com/aerospike/backup-go/pkg/server/segvalidator/streamers"
)

// issueWriter writes the issues of a run to the writer the validator was given,
// one models.Issue per line as JSON, as they are found. Nothing is buffered:
// every issue is one Write, so a reader following the writer sees it at once,
// and a caller wanting fewer writes wraps the writer in a bufio.Writer it
// flushes itself. It is safe for concurrent use. The first write that fails
// fails every write after it, so the run stops rather than losing issues.
type issueWriter struct {
	mu      sync.Mutex
	enc     *json.Encoder
	written int64
	err     error
}

// newIssueWriter creates an issue writer writing to w.
func newIssueWriter(w io.Writer) *issueWriter {
	enc := json.NewEncoder(w)
	// Paths and messages are written as they are, not escaped for HTML.
	enc.SetEscapeHTML(false)

	return &issueWriter{enc: enc}
}

// write writes one issue.
func (w *issueWriter) write(issue *models.Issue) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.err != nil {
		return w.err
	}

	if err := w.enc.Encode(issue); err != nil {
		w.err = fmt.Errorf("failed to write validation issue: %w", err)

		return w.err
	}

	w.written++

	return nil
}

// count is the number of issues written.
func (w *issueWriter) count() int64 {
	w.mu.Lock()
	defer w.mu.Unlock()

	return w.written
}

// segmentIssue describes a segment that failed a check, pointing at the
// offending record when the failure came from parsing one.
func segmentIssue(seg *streamers.Segment, err error) *models.Issue {
	issue := &models.Issue{
		Kind:      models.IssueKindSegment,
		Stream:    string(seg.Stream),
		Namespace: seg.Namespace,
		Manifest:  seg.Manifest,
		Segment:   seg.Path,
		Error:     err.Error(),
	}

	if recErr, ok := errors.AsType[*segment.RecordError](err); ok {
		index, offset := recErr.Index, recErr.Offset
		issue.RecordIndex = &index
		issue.Offset = &offset
	}

	return issue
}

// manifestIssue describes a manifest a restore trips over.
func manifestIssue(stream streamers.Stream, namespace, manifestPath string, err error) *models.Issue {
	return &models.Issue{
		Kind:      models.IssueKindManifest,
		Stream:    string(stream),
		Namespace: namespace,
		Manifest:  manifestPath,
		Error:     err.Error(),
	}
}

// commitIssue describes a commit record a restore refuses to start from, for
// refusal.
func commitIssue(commit *streamers.CommitRecord, refusal error) *models.Issue {
	return &models.Issue{
		Kind:         models.IssueKindCommit,
		Namespace:    commit.Namespace,
		CommitRecord: commit.Path,
		Error:        refusal.Error(),
	}
}

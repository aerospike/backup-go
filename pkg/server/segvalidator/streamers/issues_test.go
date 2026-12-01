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
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// issueLog keeps the manifest issues a run hands to its handler.
type issueLog struct {
	mu     sync.Mutex
	issues []ManifestIssue
}

// handle is the Handlers.Issue of the runs the log keeps the issues of.
func (l *issueLog) handle(issue *ManifestIssue) error {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.issues = append(l.issues, *issue)

	return nil
}

// all returns the issues kept so far.
func (l *issueLog) all() []ManifestIssue {
	l.mu.Lock()
	defer l.mu.Unlock()

	return append([]ManifestIssue(nil), l.issues...)
}

// issueLogs keeps the issue log of every streamer a test runs, so that a run
// handed a streamer reports to the log a test reads.
var issueLogs sync.Map

// issuesOf returns the issue log the runs of s report to.
func issuesOf(s *Streamer) *issueLog {
	log, _ := issueLogs.LoadOrStore(s, &issueLog{})

	l, ok := log.(*issueLog)
	if !ok {
		panic("issue log of another type")
	}

	return l
}

// errHandler is what a handler that cannot take what it is handed returns.
var errHandler = errors.New("handler failed")

const (
	// msgHandedOverAfterFailure is what a run handed over after its handler
	// failed.
	msgHandedOverAfterFailure = "handed over after the handler failed"
	// msgNamedAfterFailure is what a run named after its handler failed.
	msgNamedAfterFailure = "segments named after the handler failed"
)

// A run stops on the first error a handler returns, and returns it, and the
// run is stopped indeed: it names no more segments.
func TestStreamAll_HandlerFailureStopsTheRun(t *testing.T) {
	t.Parallel()

	const (
		partitions = 20
		perPart    = 2
		nodes      = 2
		perNode    = 2
		total      = partitions*perPart + nodes*perNode
	)

	tests := []struct {
		name string
		// giveHandlers fail through calls.
		giveHandlers func(calls *atomic.Int64) Handlers
		// wantNone tells that the run names no segment at all.
		wantNone bool
	}{
		{
			name: "issue",
			giveHandlers: func(calls *atomic.Int64) Handlers {
				return Handlers{Issue: func(*ManifestIssue) error {
					calls.Add(1)

					return errHandler
				}}
			},
		},
		{
			// The commit record is read before any segment is named.
			name: "commit",
			giveHandlers: func(calls *atomic.Int64) Handlers {
				return Handlers{Commit: func(*CommitRecord) error {
					calls.Add(1)

					return errHandler
				}}
			},
			wantNone: true,
		},
		{
			name: "change stream manifest",
			giveHandlers: func(calls *atomic.Int64) Handlers {
				return Handlers{ChangeManifest: func(*ChangeManifest) error {
					calls.Add(1)

					return errHandler
				}}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// The first manifest listed is broken, and the change stream
			// is walked after the query stream, one node after the other.
			b := newTestBackupTree(t, partitions, perPart, nodes, perNode)
			b.put(b.manifestPath(0), nil)

			root := t.TempDir()
			writeBackup(t, root, b)
			s := newTestStreamer(t, &localStore{root: root}, WithConcurrency(1))

			var calls atomic.Int64

			out := make(chan Segment)
			done := make(chan error, 1)

			go func() { done <- s.StreamAll(t.Context(), out, tt.giveHandlers(&calls)) }()

			var named int

			for range out {
				named++
			}

			require.ErrorIs(t, <-done, errHandler)
			assert.EqualValues(t, 1, calls.Load(), msgHandedOverAfterFailure)

			if tt.wantNone {
				assert.Zero(t, named, msgNamedAfterFailure)

				return
			}

			assert.Less(t, named, total, msgNamedAfterFailure)
		})
	}
}

// A sampled run stops on the first error a handler returns, and returns it.
func TestStreamSample_HandlerFailureStopsTheRun(t *testing.T) {
	t.Parallel()

	b := newTestBackupTree(t, 4, 2, 0, 0)
	b.put(b.manifestPath(0), nil)

	root := t.TempDir()
	writeBackup(t, root, b)
	s := newTestStreamer(t, &localStore{root: root})

	var calls atomic.Int64

	handlers := Handlers{Issue: func(*ManifestIssue) error {
		calls.Add(1)

		return errHandler
	}}

	err := drain(func(out chan<- Segment) error { return s.StreamSample(t.Context(), 8, false, out, handlers) })
	require.ErrorIs(t, err, errHandler)
	assert.EqualValues(t, 1, calls.Load(), msgHandedOverAfterFailure)
}

// A run without an issue handler counts its issues all the same.
func TestStreaming_IssuesAreCountedWithoutAHandler(t *testing.T) {
	t.Parallel()

	b := newTestBackupTree(t, 2, 2, 0, 0)
	b.put(b.manifestPath(0), nil)

	for _, sc := range storesOf(t, b) {
		t.Run(sc.name, func(t *testing.T) {
			t.Parallel()

			s := newTestStreamer(t, sc.store)
			collect(t, func(out chan<- Segment) error { return s.StreamAll(t.Context(), out, Handlers{}) })

			assert.EqualValues(t, 1, s.Stats().ManifestIssues)
		})
	}
}

// A sampled run reads every manifest a restore reads to count their records,
// so it reports every broken manifest, whether or not the sample picked it,
// and each of them once.
func TestStreamSample_EveryBrokenManifestIsReportedOnce(t *testing.T) {
	t.Parallel()

	const partitions = 6

	tests := []struct {
		name       string
		giveSample int
	}{
		{name: "sample smaller than the backup", giveSample: 1},
		{name: "sample of every segment", giveSample: partitions * 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := newTestBackupTree(t, partitions, 2, 0, 0)
			broken := []string{b.manifestPath(1), b.manifestPath(4)}

			for _, m := range broken {
				b.put(m, []byte(`{"segments":[`))
			}

			for _, sc := range storesOf(t, b) {
				t.Run(sc.name, func(t *testing.T) {
					t.Parallel()

					s := newTestStreamer(t, sc.store)
					issues := &issueLog{}

					collect(t, func(out chan<- Segment) error {
						return s.StreamSample(t.Context(), tt.giveSample, false, out, Handlers{Issue: issues.handle})
					})

					reported := make([]string, 0, len(broken))
					for _, issue := range issues.all() {
						require.ErrorIs(t, issue.Err, ErrManifestUnusable)
						assert.Equal(t, QueryStream, issue.Stream)
						reported = append(reported, issue.Path)
					}

					assert.ElementsMatch(t, broken, reported)
					assert.EqualValues(t, len(broken), s.Stats().ManifestIssues)
				})
			}
		})
	}
}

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
	"fmt"
	"sync"

	"github.com/aerospike/backup-go/errclass"
)

// ManifestIssue describes something wrong with the manifests of a backup that
// a restore of it trips over: a manifest a restore reads that cannot be read,
// that names its segments in a way the server refuses, or a stream a restore
// cannot be made of.
type ManifestIssue struct {
	// Err is what is wrong.
	Err error
	// Stream is the stream the manifest belongs to.
	Stream Stream
	// Namespace is the namespace the manifest belongs to.
	Namespace string
	// Path locates the manifest, or the directory of the stream when the
	// issue is not one of a single manifest.
	Path string
}

// ChangeManifest describes a change stream manifest a run over every segment
// read whole, once it named every segment the manifest records.
type ChangeManifest struct {
	// Namespace is the namespace the manifest belongs to.
	Namespace string
	// Path locates the manifest.
	Path string
	// Records is the num_records of the manifest, the number of records its
	// segments hold together, or nil when it records none.
	Records *int64
	// Segments is the number of segments the manifest records, every one of
	// which was named to the caller.
	Segments int64
}

// Handlers are handed what a run learns on its way, as it learns it. Each of
// them may be nil, which discards what it would be handed; manifest issues are
// counted in Stats all the same. They may be called from several goroutines at
// once. A run stops on the first error any of them returns, and returns that
// error; nothing is handed to them after that but for what was handed to them
// at the same time.
type Handlers struct {
	// Started is called once the run started, after Stats was cleared of
	// what the run before it reported and before anything else is handed
	// over. A run that does not start, such as one started while another
	// goes on, does not call it.
	Started func()
	// Finished is handed what Stats reports of the run once it is over,
	// before the streamer serves another run, which clears Stats. A run that
	// did not start does not call it.
	Finished func(stats *Stats)
	// Issue is handed every manifest issue the run meets.
	Issue func(issue *ManifestIssue) error
	// Commit is handed the commit record of the backup as soon as it is read,
	// before any segment is named.
	Commit func(commit *CommitRecord) error
	// ChangeManifest is handed every change stream manifest a run over every
	// segment reads whole, once every segment it records is named. A sampled
	// run hands over none.
	ChangeManifest func(manifest *ChangeManifest) error
}

// runSink passes what one run learns to the handlers of the run, and stops the
// run on the first error they return.
type runSink struct {
	handlers Handlers
	cancel   context.CancelCauseFunc

	mu  sync.Mutex
	err error
}

// failed reports whether a handler failed, after which nothing is handed to
// them.
func (sink *runSink) failed() bool {
	sink.mu.Lock()
	defer sink.mu.Unlock()

	return sink.err != nil
}

// fail records the first error a handler returned and stops the run with it.
func (sink *runSink) fail(err error) {
	sink.mu.Lock()
	defer sink.mu.Unlock()

	if sink.err == nil {
		sink.err = err
		sink.cancel(err)
	}
}

// ErrRunning is returned by a run started while another run of the same
// streamer goes on. A streamer serves one run at a time: a run counts into the
// stats of the streamer and hands what it learns to the handlers of the run.
var ErrRunning = fmt.Errorf("%w: the streamer is serving another run", errclass.ErrInvalidConfig)

// startRun prepares the stats and the sink of a run handing what it learns to
// handlers, and returns the context the run goes on under, canceled once a
// handler fails, and what ends the run. It fails with ErrRunning while another
// run goes on.
func (s *Streamer) startRun(ctx context.Context, handlers Handlers,
) (runCtx context.Context, end func(), err error) {
	if !s.running.CompareAndSwap(false, true) {
		return nil, nil, ErrRunning
	}

	s.stats.reset()

	runCtx, cancel := context.WithCancelCause(ctx)
	s.sink = &runSink{handlers: handlers, cancel: cancel}

	if handlers.Started != nil {
		handlers.Started()
	}

	return runCtx, func() {
		cancel(nil)

		if handlers.Finished != nil {
			stats := s.stats.snapshot()
			handlers.Finished(&stats)
		}

		// Every goroutine of the run is over, so the handlers, and whatever
		// they hold, are let go of.
		s.sink = nil
		s.running.Store(false)
	}, nil
}

// runErr is what a run started with ctx that ended with err returns: the error
// of the handler that failed, as the run was stopped for it, or the error of
// ctx once the caller stopped the run. A read the stopping run broke off may
// fail as the storage failing, which it is not.
func (s *Streamer) runErr(ctx context.Context, err error) error {
	s.sink.mu.Lock()
	defer s.sink.mu.Unlock()

	if s.sink.err != nil {
		return s.sink.err
	}

	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
	}

	return err
}

// reportIssue counts a manifest issue and hands it to the run.
func (s *Streamer) reportIssue(stream Stream, namespace, manifestPath string, err error) {
	s.stats.manifestIssues.Add(1)

	sink := s.sink
	if sink == nil || sink.handlers.Issue == nil || sink.failed() {
		return
	}

	issue := ManifestIssue{Err: err, Stream: stream, Namespace: namespace, Path: manifestPath}
	if herr := sink.handlers.Issue(&issue); herr != nil {
		sink.fail(fmt.Errorf("failed to report the manifest issue at %s: %w", manifestPath, herr))
	}
}

// reportCommit hands the commit record to the run.
func (s *Streamer) reportCommit(commit *CommitRecord) {
	sink := s.sink
	if sink == nil || sink.handlers.Commit == nil || sink.failed() {
		return
	}

	if herr := sink.handlers.Commit(commit); herr != nil {
		sink.fail(fmt.Errorf("failed to report the commit record %s: %w", commit.Path, herr))
	}
}

// reportChangeManifest hands a change stream manifest read whole to the run.
func (s *Streamer) reportChangeManifest(u *unit, m file, header *manifestHeader, segments int64) {
	sink := s.sink
	if sink == nil || sink.handlers.ChangeManifest == nil || sink.failed() {
		return
	}

	manifest := ChangeManifest{
		Namespace: cmp.Or(header.Namespace, u.namespace),
		Path:      m.Path,
		Records:   header.Records,
		Segments:  segments,
	}

	if herr := sink.handlers.ChangeManifest(&manifest); herr != nil {
		sink.fail(fmt.Errorf("failed to report change stream manifest %s: %w", m.Path, herr))
	}
}

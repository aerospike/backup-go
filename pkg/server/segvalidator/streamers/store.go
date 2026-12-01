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
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"

	"github.com/aerospike/backup-go/errclass"
	"github.com/aerospike/backup-go/models"
)

// errStopListing ends a listing early without failing it. A sampler asks for a
// page or two of a directory that may hold millions of files, and this is how
// it says it has seen enough.
var errStopListing = errors.New("listing stopped")

// ErrSegmentMissing is returned by OpenSegment for a segment the storage does
// not hold. A manifest naming a segment that is gone is the one failure a
// validator cannot find by reading segments alone.
var ErrSegmentMissing = fmt.Errorf("%w: segment does not exist", errclass.ErrNotFound)

// file is one file of a backup, as a listing describes it: where it is and how
// big the storage says it is. Nothing is downloaded to produce one.
type file struct {
	// Path locates the file from the root of the storage, slash separated and
	// starting with the backup id.
	Path string
	// Size is the size the storage reports, in bytes.
	Size int64
}

// levelEntry is one entry of a directory: a directory below it, or a file in
// it. What is below a directory of a level is not part of the level.
type levelEntry struct {
	file
	// Name is the entry within its directory, with no path in front of it.
	Name string
	// IsDir tells a directory from a file.
	IsDir bool
}

// store is the storage a backup lives in, reduced to the three operations this
// package needs. A local directory and an object storage differ in how they
// answer them and in nothing else, so the layout of a backup, the walking of it
// and the sampling of it are written once, above this interface.
//
// Implementations are safe for concurrent use, and every path is slash
// separated and relative to the root of the storage.
type store interface {
	// listLevel calls fn for every entry directly below dir, the directories
	// of that level included and whatever is below them excluded, and stops
	// without failing when fn returns errStopListing. A directory that does
	// not exist yields nothing.
	//
	// This is how the shape of a backup is discovered: naming the partitions
	// of a stream costs one request per thousand of them, whatever the number
	// of segments below them.
	listLevel(ctx context.Context, dir string, fn func(levelEntry) error) error

	// listFiles calls fn for every file below dir, recursively, and stops
	// without failing when fn returns errStopListing. A directory that does
	// not exist yields nothing. The files come in the lexical order of their
	// paths when sorted is set, which keeps a seeded sample drawn from a
	// directory repeatable, and in no particular order otherwise, which a
	// local directory hands over a batch of entries at a time rather than
	// reading it whole to sort it.
	listFiles(ctx context.Context, dir string, sorted bool, fn func(file) error) error

	// listPaths calls fn with the path of every file below dir, recursively,
	// in no particular order, and stops like listFiles does. It is listFiles
	// for a caller that needs no more than the paths, which a local directory
	// hands over without reading anything about every file.
	listPaths(ctx context.Context, dir string, fn func(string) error) error

	// open reads one file, returning ErrSegmentMissing when there is no such
	// file. It is the only operation of this interface that transfers the
	// contents of a backup.
	open(ctx context.Context, path string) (io.ReadCloser, error)
}

// retrier is a store whose downloads can be retried.
type retrier interface {
	// withRetry returns the store retrying its downloads by policy.
	withRetry(policy *models.RetryPolicy, logger *slog.Logger) store
}

// storageBody is a download of a store. An error reading it, but for the end of
// it, is the storage failing to serve it, which is an errclass.ErrStorage
// whatever the error is, an unexpected end of it included: what was downloaded
// is not what the storage holds, and says nothing about it. So is an end of it
// before the size the storage said the object has: a backup is not written to
// once it is over, so a download ending early is one the storage broke off.
type storageBody struct {
	io.ReadCloser

	path string
	// size is the size the storage said the object has, unknownSize when it
	// did not say, and read how much of it was read.
	size int64
	read int64
}

// storageErr marks err as the storage failing, when the store reporting it did
// not mark it so itself.
func storageErr(err error) error {
	if errors.Is(err, errclass.ErrStorage) {
		return err
	}

	return fmt.Errorf("%w: %w", errclass.ErrStorage, err)
}

// unknownSize is the size of a download the storage said no size of.
const unknownSize = -1

// newStorageBody wraps a download of path, of size bytes or unknownSize.
func newStorageBody(body io.ReadCloser, storagePath string, size int64) *storageBody {
	return &storageBody{ReadCloser: body, path: storagePath, size: size}
}

func (b *storageBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	b.read += int64(n)

	switch {
	case err == nil:
	case errors.Is(err, io.EOF):
		if b.size != unknownSize && b.read < b.size {
			err = fmt.Errorf("%w: read %s: %d of %d bytes: %w",
				errclass.ErrStorage, b.path, b.read, b.size, io.ErrUnexpectedEOF)
		}
	default:
		err = fmt.Errorf("%w: read %s: %w", errclass.ErrStorage, b.path, err)
	}

	return n, err
}

// limitable is a store whose requests can share a limit. A store wrapping
// another one implements it by wrapping what the inner store's limited
// returns; one that does not is used without a limit.
type limitable interface {
	// limited returns the same store, starting no more requests at once than
	// limit lets it. A slot is held for the request alone, never while a
	// caller is handed what it returned.
	limited(limit *limiter) store
}

// stopped turns the way a caller says it has seen enough into the end of a
// listing, and leaves every other error alone.
func stopped(err error) error {
	if errors.Is(err, errStopListing) {
		return nil
	}

	return err
}

// listDirs collects the names of the directories directly below dir.
func listDirs(ctx context.Context, st store, dir string) ([]string, error) {
	var dirs []string

	err := st.listLevel(ctx, dir, func(entry levelEntry) error {
		if entry.IsDir {
			dirs = append(dirs, entry.Name)
		}

		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("%w: list %s: %w", errclass.ErrStorage, dir, err)
	}

	return dirs, nil
}

// limiter bounds the requests running at once, whichever part of a run sends
// them. A nil limiter bounds nothing.
type limiter struct {
	slots chan struct{}
}

// newLimiter creates a limiter of n slots.
func newLimiter(n int) *limiter {
	return &limiter{slots: make(chan struct{}, max(n, 1))}
}

// acquire takes a slot, waiting for one to be given back, or gives up when ctx
// is done.
func (l *limiter) acquire(ctx context.Context) error {
	if l == nil {
		return nil
	}

	select {
	case l.slots <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// release gives back a slot taken by acquire.
func (l *limiter) release() {
	if l == nil {
		return
	}

	<-l.slots
}

// send hands v to ch, giving up when ctx is done, so a canceled run never
// blocks on a consumer that stopped reading.
func send[T any](ctx context.Context, ch chan<- T, v T) error {
	select {
	case ch <- v:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// maxReservoirPrealloc bounds what a reservoir reserves before it has been
// offered anything.
const maxReservoirPrealloc = 1024

// reservoir keeps a uniform random sample of a stream whose length is unknown
// until it ends. Every value offered has the same chance of being in the
// sample, and nothing but the sample is kept, so a directory of any size costs
// n values of memory.
type reservoir[T any] struct {
	rnd    *rand.Rand
	picked []T
	n      int
	seen   int64
}

// newReservoir creates a reservoir of n values drawing its randomness from rnd.
// The sample grows into whatever it is offered rather than being reserved
// upfront, so asking for a sample far larger than the directory it is drawn
// from costs what the directory holds and not what was asked for.
func newReservoir[T any](n int, rnd *rand.Rand) *reservoir[T] {
	return &reservoir[T]{rnd: rnd, picked: make([]T, 0, min(max(n, 0), maxReservoirPrealloc)), n: n}
}

// offer submits one value of the stream to the sample.
func (r *reservoir[T]) offer(v T) {
	if len(r.picked) < r.n {
		r.picked = append(r.picked, v)
	} else if i := r.rnd.Int64N(r.seen + 1); i < int64(r.n) {
		// The value takes the place of one already picked, with the
		// probability that keeps the sample uniform.
		r.picked[i] = v
	}

	r.seen++
}

// result returns the sample.
func (r *reservoir[T]) result() []T {
	return r.picked
}

// share is the part of what is left of a quota that the next of several sources
// is asked for. A source that has less to give than its share leaves the rest to
// the sources after it.
func share(remaining, sources int) int {
	if sources <= 1 {
		return remaining
	}

	return (remaining + sources - 1) / sources
}

// substream returns the random source the nth piece of work of a run draws
// from. Every piece of work owns one, so a sample depends on the seed alone and
// not on the order in which concurrent listings happen to finish.
func substream(seed uint64, n int) *rand.Rand {
	//nolint:gosec // Sampling does not need a cryptographic source.
	return rand.New(rand.NewPCG(seed, uint64(n)))
}

// shuffle reorders a slice in place.
func shuffle[T any](s []T, rnd *rand.Rand) {
	rnd.Shuffle(len(s), func(i, j int) {
		s[i], s[j] = s[j], s[i]
	})
}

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
	"fmt"
	"hash/maphash"
	"log/slog"
	"path"
	"slices"
	"sync"

	"golang.org/x/sync/errgroup"
)

// A full run reads what the manifests promise, and then makes sure the storage
// holds nothing beyond it. A segment no manifest names is not part of the
// backup a restore would read: it is the leftover of an interrupted flush, or
// the sign of a manifest that never made it.
//
// Finding them cannot cost a set of every segment of the backup, so it costs a
// count instead. The manifests say how many segments each directory should
// hold, a listing says how many it does, and only a directory holding another
// number than it should is looked at closely, by reading its manifests again to
// name the segments they record. A directory holding fewer is looked at too: a
// segment the storage lost would otherwise hide one no manifest names. What is
// held is therefore one number per directory, plus the contents of the
// directories that turned out to be wrong.

// recorded is what the manifests of a unit said about the directories of its
// data: how many segments each of them holds, and which manifests to ask again
// when one of them holds more. It is written by every manifest being read at
// once.
type recorded struct {
	mu   sync.Mutex
	dirs map[string]*recordedDir
	// broken are the manifests that broke halfway as they were read, which
	// recorded the segments they named before that.
	broken map[string]bool
}

// recordedDir is what the manifests recorded about one directory.
type recordedDir struct {
	// manifests are the manifests that recorded a segment of the directory.
	manifests []string
	// segments are the segments they recorded in it.
	segments dirSegments
}

// newRecorded creates an empty record.
func newRecorded() *recorded {
	return &recorded{dirs: make(map[string]*recordedDir), broken: make(map[string]bool)}
}

// broke notes that a manifest broke as it was read.
func (r *recorded) broke(manifest string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.broken[manifest] = true
}

// brokeBefore reports whether a manifest broke when it was first read.
func (r *recorded) brokeBefore(manifest string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.broken[manifest]
}

// add notes that a manifest recorded the segment at segmentPath in dir.
func (r *recorded) add(dir, manifest, segmentPath string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	found, ok := r.dirs[dir]
	if !ok {
		found = &recordedDir{}
		r.dirs[dir] = found
	}

	found.segments = found.segments.with(segmentPath)

	// A directory is described by a handful of manifests, and the segments of
	// one manifest arrive together, so this stays a comparison or two.
	if !slices.Contains(found.manifests, manifest) {
		found.manifests = append(found.manifests, manifest)
	}
}

// of returns what was recorded about a directory.
func (r *recorded) of(dir string) recordedDir {
	r.mu.Lock()
	defer r.mu.Unlock()

	found, ok := r.dirs[dir]
	if !ok {
		return recordedDir{}
	}

	return recordedDir{manifests: slices.Clone(found.manifests), segments: found.segments}
}

// streamUnrecorded sends the segments of a unit that no manifest named.
//
// The segments of the data directories are counted per directory, which the
// count of the backup running alongside has done already: what it found is
// used, and the directories are listed here only when it gave up on the unit.
// A directory holding as many segments as its manifests recorded is left
// alone; that is the answer for a backup that is in order, and it costs no
// listing of its own and no memory.
func (s *Streamer) streamUnrecorded(ctx context.Context, u *unit, uc *unitCount, rec *recorded,
	out chan<- Segment,
) error {
	counted, ok, err := uc.wait(ctx)
	if err != nil {
		return err
	}

	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(s.options.concurrency)

	if ok {
		for dir, found := range counted {
			if found == rec.of(dir).segments {
				continue
			}

			g.Go(func() error {
				return s.sendUnrecorded(gctx, u, dir, rec, nil, out)
			})
		}
	} else {
		for _, partition := range u.partitions {
			g.Go(func() error {
				return s.reconcilePartition(gctx, u, partition, rec, out)
			})
		}
	}

	// The segments of the data directory itself were named while the
	// partitions were, so they are counted without listing anything again.
	if len(u.loose) > 0 && loose(u) != rec.of(u.data()).segments {
		g.Go(func() error {
			return s.sendUnrecorded(gctx, u, u.data(), rec, u.loose, out)
		})
	}

	return g.Wait()
}

// loose is which segments the data directory of u holds itself.
func loose(u *unit) dirSegments {
	var held dirSegments

	for _, f := range u.loose {
		held = held.with(f.Path)
	}

	return held
}

// reconcilePartition lists what one partition holds and reconciles the
// directories holding other segments than their manifests recorded.
func (s *Streamer) reconcilePartition(ctx context.Context, u *unit, partition string, rec *recorded,
	out chan<- Segment,
) error {
	_, listed, err := s.segmentsByDir(ctx, u, partition, true)
	if err != nil {
		return fmt.Errorf("list segments of %s: %w", u.partition(partition), err)
	}

	for found, held := range listed {
		if held == rec.of(found).segments {
			continue
		}

		if err := s.sendUnrecorded(ctx, u, found, rec, nil, out); err != nil {
			return err
		}
	}

	return nil
}

// sendUnrecorded names the segments of one directory that no manifest recorded
// and sends them.
//
// The manifests of the directory are read again to do it, which is the price of
// not having held what they said the first time. Only a directory that turned
// out to hold other segments than its manifests recorded is worth that, and it
// holds what one directory holds.
func (s *Streamer) sendUnrecorded(ctx context.Context, u *unit, dir string, rec *recorded, known []file,
	out chan<- Segment,
) error {
	found := rec.of(dir)
	seed := maphash.MakeSeed()

	names, err := s.recordedNames(ctx, u, dir, found.manifests, rec, seed)
	if err != nil {
		return err
	}

	// Without the names, every segment of the directory would look like one
	// nothing recorded, which is worse than saying nothing about it.
	if names == nil {
		return nil
	}

	emit := func(f file) error {
		if path.Dir(f.Path) != dir || !isSegment(f.Path) {
			return nil
		}

		if _, ok := names[maphash.String(seed, f.Path)]; ok {
			return nil
		}

		s.stats.segments.Add(1)

		seg := u.segmentOf(f)
		seg.Unrecorded = true

		return send(ctx, out, seg)
	}

	if known != nil {
		for _, f := range known {
			if err := emit(f); err != nil {
				return err
			}
		}

		return nil
	}

	if err := s.store.listFiles(ctx, dir, false, emit); err != nil {
		return fmt.Errorf("list segments of %s: %w", dir, err)
	}

	return nil
}

// recordedNames reads the manifests of one directory again and returns the
// segments they record in it, as hashes of their paths: what is needed of them
// is whether a listed segment is one of them.
//
// A manifest that broke the first time it was read breaks where it did again,
// so the segments it records before that are the ones it was taken to record,
// and the rest of the directory is what no manifest names, as it is for a
// manifest that breaks before its first segment. A manifest that was read
// whole and breaks now leaves the names short of what was recorded, so
// nothing at all is returned, and no error: nothing can be concluded about
// what the directory holds. A storage that fails to serve them, or a run that
// stopped reading them, is the error returned: the backup cannot be read,
// which ends the run rather than passing over the directory.
func (s *Streamer) recordedNames(ctx context.Context, u *unit, dir string, manifests []string, rec *recorded,
	seed maphash.Seed,
) (map[uint64]struct{}, error) {
	names := make(map[uint64]struct{})

	for _, manifestPath := range manifests {
		err := s.readRecordedNames(ctx, u, dir, file{Path: manifestPath}, seed, names)
		if err != nil {
			if !isManifestIssue(ctx, err) {
				return nil, fmt.Errorf("failed to read manifest %s again: %w", manifestPath, err)
			}

			s.logger.DebugContext(ctx, "manifest could not be read again",
				slog.String("namespace", u.namespace),
				slog.String("manifest", manifestPath),
				slog.Any("error", err),
			)

			// A manifest that broke the first time it was read was reported
			// then, and what it recorded before it broke is in names already.
			if !rec.brokeBefore(manifestPath) {
				return nil, nil
			}
		}
	}

	return names, nil
}

// readRecordedNames adds the segments one manifest records in a directory to
// names, those it records before it breaks included.
func (s *Streamer) readRecordedNames(ctx context.Context, u *unit, dir string, m file, seed maphash.Seed,
	names map[uint64]struct{},
) error {
	body, err := s.store.open(ctx, m.Path)
	if err != nil {
		return err
	}
	defer body.Close()

	header := manifestHeader{Namespace: u.namespace}

	return decodeManifest(body, &header, func(record manifestSegment) error {
		seg, err := u.segmentOfRecord(m, header, record)
		if err != nil {
			return err
		}

		if path.Dir(seg.Path) == dir {
			names[maphash.String(seed, seg.Path)] = struct{}{}
		}

		return nil
	})
}

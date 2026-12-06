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
	"fmt"
	"path"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// testOtherNS is a namespace the test backup does not hold.
const testOtherNS = "other-ns"

// commitBody is a commit record of a complete backup of namespace.
func commitBody(namespace, backupType string) []byte {
	bound := ""
	if backupType == BackupTypeIncremental {
		bound = `,"modified_after_unix_s":1700000000`
	}

	return []byte(`{"status":"complete","namespace":"` + namespace + `","backup_type":"` +
		backupType + `"` + bound + `}`)
}

// The server restores a partition from a bounded number of manifests and fails
// the restore of a partition that has more.
func TestStreaming_PartitionWithTooManyManifests(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		giveExtra int
		wantIssue bool
	}{
		{name: "as many as the server restores", giveExtra: maxManifestsPerPartition - 1},
		{name: "one more than the server restores", giveExtra: maxManifestsPerPartition, wantIssue: true},
	}

	for _, tt := range tests {
		b := newTestBackupTree(t, 2, 1, 0, 0)
		b.put(testMetadataPath, commitBody(testNS, BackupTypeFull))

		root := path.Join(testBackupID, namespacesDir, testNS, string(QueryStream), manifestDir)
		for i := range tt.giveExtra {
			b.put(path.Join(root, fmt.Sprintf(testManifestName, 0, 0x100+i)), testManifest(0, nil))
		}

		dir := t.TempDir()
		writeBackup(t, dir, b)

		// A sampled run checks every manifest too, and reports each issue
		// once.
		for runName, run := range streamRuns(t.Context(), 1) {
			t.Run(tt.name+"/"+runName, func(t *testing.T) {
				t.Parallel()

				s := newTestStreamer(t, &localStore{root: dir})

				collect(t, func(out chan<- Segment) error { return run(s, out) })

				issues := issuesOf(s).all()
				if !tt.wantIssue {
					assert.Empty(t, issues)
					return
				}

				require.Len(t, issues, 1)
				require.ErrorIs(t, issues[0].Err, ErrManifestUnusable)
			})
		}
	}
}

// A namespace a restore finds no query stream manifest for fails the restore,
// unless the backup is incremental and so restorable as part of a list, or its
// complete commit record names the namespace and so proves it an empty backup.
func TestStreamAll_EmptyNamespaces(t *testing.T) {
	t.Parallel()

	queryDir := func(namespace string) string {
		return path.Join(testBackupID, namespacesDir, namespace, string(QueryStream), manifestDir)
	}

	tests := []struct {
		name          string
		giveCommit    []byte
		givePartition int
		wantEmpty     []string
		wantIssues    []string
	}{
		{
			name:          "full backup in order",
			giveCommit:    commitBody(testNS, BackupTypeFull),
			givePartition: 1,
		},
		{
			name:       "full backup of a namespace without query manifests",
			giveCommit: commitBody(testNS, BackupTypeFull),
			wantEmpty:  []string{testNS},
		},
		{
			name:       "full backup without a status, of a namespace without query manifests",
			giveCommit: []byte(`{"namespace":"` + testNS + `","backup_type":"full"}`),
			wantEmpty:  []string{testNS},
			wantIssues: []string{queryDir(testNS)},
		},
		{
			name:       "incremental backup of a namespace without query manifests",
			giveCommit: commitBody(testNS, BackupTypeIncremental),
			wantEmpty:  []string{testNS},
		},
		{
			name:          "commit record naming a namespace the storage does not hold",
			giveCommit:    commitBody(testOtherNS, BackupTypeFull),
			givePartition: 1,
			wantEmpty:     []string{testOtherNS},
		},
		{
			name:       "commit record naming another namespace than the one without query manifests",
			giveCommit: commitBody(testOtherNS, BackupTypeFull),
			wantEmpty:  []string{testOtherNS, testNS},
			wantIssues: []string{queryDir(testNS)},
		},
		{
			name:       "no commit record",
			wantEmpty:  []string{testNS},
			wantIssues: []string{queryDir(testNS)},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := newTestBackupTree(t, tt.givePartition, 1, 1, 1)
			if tt.giveCommit != nil {
				b.put(testMetadataPath, tt.giveCommit)
			}

			dir := t.TempDir()
			writeBackup(t, dir, b)
			s := newTestStreamer(t, &localStore{root: dir})

			collect(t, func(out chan<- Segment) error {
				return s.StreamAll(t.Context(), out, Handlers{Issue: issuesOf(s).handle})
			})

			stats := s.Stats()
			issues := issuesOf(s).all()
			assert.Equal(t, tt.wantEmpty, stats.EmptyNamespaces)

			paths := make([]string, 0, len(issues))

			for _, issue := range issues {
				require.ErrorIs(t, issue.Err, ErrNoQueryManifests)
				assert.Equal(t, QueryStream, issue.Stream)
				paths = append(paths, issue.Path)
			}

			assert.ElementsMatch(t, tt.wantIssues, paths)
		})
	}
}

// A sample counts the records of every manifest, which lists them in full, so
// it tells a namespace without query stream manifests as a full run does.
func TestStreamSample_EmptyNamespacesAreDetermined(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		giveCommit []byte
		wantEmpty  []string
		wantIssue  bool
	}{
		{
			name:       "commit record naming the namespace",
			giveCommit: commitBody(testNS, BackupTypeFull),
			wantEmpty:  []string{testNS},
		},
		{
			name:       "commit record naming another namespace",
			giveCommit: commitBody(testOtherNS, BackupTypeFull),
			wantEmpty:  []string{testOtherNS, testNS},
			wantIssue:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := newTestBackupTree(t, 0, 0, 1, 1)
			b.put(testMetadataPath, tt.giveCommit)

			dir := t.TempDir()
			writeBackup(t, dir, b)
			s := newTestStreamer(t, &localStore{root: dir})

			collect(t, func(out chan<- Segment) error {
				return s.StreamSample(t.Context(), 10, false, out, Handlers{Issue: issuesOf(s).handle})
			})

			stats := s.Stats()
			issues := issuesOf(s).all()
			assert.Equal(t, tt.wantEmpty, stats.EmptyNamespaces)

			if !tt.wantIssue {
				assert.Empty(t, issues)
				return
			}

			require.Len(t, issues, 1)
			require.ErrorIs(t, issues[0].Err, ErrNoQueryManifests)
		})
	}
}

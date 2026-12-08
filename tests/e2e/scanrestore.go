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

//go:build integration

package e2e

import (
	"context"
	"encoding/hex"
	"os"
	"path/filepath"

	as "github.com/aerospike/aerospike-client-go/v8"
	"github.com/aerospike/backup-go"
	"github.com/aerospike/backup-go/io/storage/local"
	"github.com/aerospike/backup-go/io/storage/options"
	"github.com/aerospike/backup-go/models"
)

// newRestoreConfig returns the library's default restore config. Tests change
// only the fields they are about.
func newRestoreConfig() *backup.ConfigRestore {
	return backup.NewDefaultRestoreConfig()
}

// restoreFromDir restores the backup in dir with cfg, through the library, waits for
// it to finish, and requires it to succeed. It returns the job's stats.
func (s *Suite) restoreFromDir(cfg *backup.ConfigRestore, dir string) *models.RestoreStats {
	s.T().Helper()

	stats, err := s.tryRestoreFromDir(cfg, dir)
	s.Require().NoError(err)

	return stats
}

// tryRestoreFromDir restores the backup in dir with cfg and returns the job's stats
// and its error, from the start or from the wait.
func (s *Suite) tryRestoreFromDir(cfg *backup.ConfigRestore, dir string) (*models.RestoreStats, error) {
	s.T().Helper()

	ctx, cancel := context.WithTimeout(s.T().Context(), backupTimeout)
	defer cancel()

	reader, err := local.NewReader(ctx, options.WithDir(dir))
	s.Require().NoError(err)

	handler, err := s.backupClient.Restore(ctx, cfg, reader)
	if err != nil {
		return nil, err
	}

	err = handler.Wait(ctx)

	return handler.GetStats(), err
}

// liveRecords returns the records of set in ns, by hex digest.
func (s *Suite) liveRecords(ns, set string) map[string]*as.Record {
	s.T().Helper()

	recordset, err := s.client.ScanAll(nil, ns, set)
	s.Require().NoError(err)

	records := make(map[string]*as.Record)

	for result := range recordset.Results() {
		s.Require().NoError(result.Err)
		records[hex.EncodeToString(result.Record.Key.Digest())] = result.Record
	}

	return records
}

// assertHolds requires set of ns to hold exactly the records want, key and bins.
// The keys of want may be of another namespace: a record is found by its set and
// user key, so this checks a restore that mapped namespaces too.
func (s *Suite) assertHolds(ns, set string, want []seededRecord) {
	s.T().Helper()

	live := s.liveRecords(ns, set)
	s.Require().Len(live, len(want), "records in %s.%s", ns, set)

	for _, w := range want {
		key, err := as.NewKey(ns, set, w.key.Value())
		s.Require().NoError(err)

		got, ok := live[hex.EncodeToString(key.Digest())]
		s.Require().Truef(ok, "record %v is missing from %s", w.key.Value(), ns)
		s.Equal(w.bins, int64Bins(got.Bins), "record %v", w.key.Value())
	}
}

// int64Bins returns bins with every int as int64: the client reads integers back as
// int, and seedRecords writes int64.
func int64Bins(bins as.BinMap) as.BinMap {
	out := make(as.BinMap, len(bins))

	for name, value := range bins {
		if i, ok := value.(int); ok {
			value = int64(i)
		}

		out[name] = value
	}

	return out
}

// backupFiles returns the contents of every file of the backup in dir.
func (s *Suite) backupFiles(dir string) [][]byte {
	s.T().Helper()

	entries, err := os.ReadDir(dir)
	s.Require().NoError(err)
	s.Require().NotEmpty(entries, "no file in the backup %s", dir)

	files := make([][]byte, 0, len(entries))

	for _, entry := range entries {
		body, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		s.Require().NoError(err)

		files = append(files, body)
	}

	return files
}

// backupSize returns the total size of the files of the backup in dir.
func (s *Suite) backupSize(dir string) int {
	s.T().Helper()

	size := 0
	for _, body := range s.backupFiles(dir) {
		size += len(body)
	}

	return size
}

// putRecords writes bins into the records with the user keys of records, in ns.
func (s *Suite) putRecords(records []seededRecord, policy *as.WritePolicy, bins as.BinMap) {
	s.T().Helper()

	for _, r := range records {
		s.Require().NoError(s.client.Put(policy, r.key, bins))
	}
}

// deleteRecords deletes records.
func (s *Suite) deleteRecords(records []seededRecord) {
	s.T().Helper()

	for _, r := range records {
		_, err := s.client.Delete(nil, r.key)
		s.Require().NoError(err)
	}
}

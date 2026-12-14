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
	"slices"

	as "github.com/aerospike/aerospike-client-go/v8"
	"github.com/aerospike/backup-go"
)

// TestNamespace backs up the whole namespace into a directory with the default
// config and checks that the backup holds every record of every set, with its
// bins, and that the job's stats count what is on disk.
func (s *ScanBackupSuite) TestNamespace() {
	records := slices.Concat(s.seedRecords(setName, 30), s.seedRecords(otherSetName, 20))

	dir, stats := s.backupToDir(newBackupConfig())

	contents := s.readBackupDir(dir)
	s.assertBackupHolds(contents, records)
	s.assertStatsMatch(stats, contents)
}

// TestSetList backs up one set out of two and checks that only its records are in
// the backup.
func (s *ScanBackupSuite) TestSetList() {
	records := s.seedRecords(setName, 30)
	s.seedRecords(otherSetName, 20)

	cfg := newBackupConfig()
	cfg.SetList = []string{setName}

	dir, stats := s.backupToDir(cfg)

	contents := s.readBackupDir(dir)
	s.assertBackupHolds(contents, records)
	s.assertStatsMatch(stats, contents)
}

// TestBinList backs up one bin out of three and checks that every record is in the
// backup holding only that bin.
func (s *ScanBackupSuite) TestBinList() {
	records := s.seedRecords(setName, 30)

	cfg := newBackupConfig()
	cfg.BinList = []string{binID}

	dir, _ := s.backupToDir(cfg)

	s.assertBackupHolds(s.readBackupDir(dir), withOnlyBins(records, binID))
}

// TestFilterExpression backs up with a filter expression of id >= 10 and checks
// that only the 20 matching records out of 30 are in the backup. The server
// evaluates the expression, so this checks the library hands it to the scan.
func (s *ScanBackupSuite) TestFilterExpression() {
	const minID = 10

	records := s.seedRecords(setName, 30)

	cfg := newBackupConfig()
	cfg.ScanPolicy = as.NewScanPolicy()
	cfg.ScanPolicy.FilterExpression = as.ExpGreaterEq(as.ExpIntBin(binID), as.ExpIntVal(minID))

	dir, stats := s.backupToDir(cfg)

	contents := s.readBackupDir(dir)
	s.assertBackupHolds(contents, filterRecords(records, func(r seededRecord) bool {
		return r.bins[binID].(int64) >= minID
	}))
	s.assertStatsMatch(stats, contents)
}

// TestPartitionFilters backs up two disjoint partition ranges, a quarter of the
// partitions each, and checks that the backup holds exactly the records whose
// digest falls in one of them: the library must scan each range and nothing else.
func (s *ScanBackupSuite) TestPartitionFilters() {
	const quarter = partitionCount / 4

	records := s.seedRecords(setName, 300)

	cfg := newBackupConfig()
	cfg.PartitionFilters = []*as.PartitionFilter{
		backup.NewPartitionFilterByRange(0, quarter),
		backup.NewPartitionFilterByRange(2*quarter, quarter),
	}
	// The library needs a worker per filter and refuses fewer.
	cfg.ParallelRead = len(cfg.PartitionFilters)

	dir, stats := s.backupToDir(cfg)

	want := filterRecords(records, func(r seededRecord) bool {
		id := r.partitionID()
		return id < quarter || (id >= 2*quarter && id < 3*quarter)
	})
	// With 300 records over 4096 partitions, both sides are all but certain to
	// be non-empty; if not, the test would not prove anything.
	s.Require().NotEmpty(want)
	s.Require().Less(len(want), len(records))

	contents := s.readBackupDir(dir)
	s.assertBackupHolds(contents, want)
	s.assertStatsMatch(stats, contents)
}

// TestParallel backs up with 8 concurrent scans into 4 files and checks that every
// record lands in the backup exactly once across them.
func (s *ScanBackupSuite) TestParallel() {
	records := s.seedRecords(setName, 1000)

	cfg := newBackupConfig()
	cfg.ParallelRead = 8
	cfg.ParallelWrite = 4

	dir, stats := s.backupToDir(cfg)

	contents := s.readBackupDir(dir)
	s.Len(contents.files, cfg.ParallelWrite, "files written")
	s.assertBackupHolds(contents, records)
	s.assertStatsMatch(stats, contents)
}

// TestFileLimit backs up with a file size limit far below the size of the data
// and checks that the backup is split across several files, each a valid ASB file
// on its own, with every record in exactly one of them.
func (s *ScanBackupSuite) TestFileLimit() {
	records := s.seedRecords(setName, 500)

	cfg := newBackupConfig()
	cfg.FileLimit = 4 << 10 // 4 KiB

	dir, stats := s.backupToDir(cfg)

	contents := s.readBackupDir(dir)
	s.Greater(len(contents.files), 1, "files written")
	s.assertBackupHolds(contents, records)
	s.assertStatsMatch(stats, contents)
}

// TestSingleFile backs up into one named file instead of a directory and checks
// that the file holds every record.
func (s *ScanBackupSuite) TestSingleFile() {
	records := s.seedRecords(setName, 30)

	file, stats := s.backupToFile(newBackupConfig())

	contents := s.readBackupFiles(file)
	s.assertBackupHolds(contents, records)
	s.assertStatsMatch(stats, contents)
}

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

// TestIndexesAndUDFs backs up a namespace holding records, a secondary index and
// a UDF, and checks that the backup holds all three as they were created.
func (s *ScanBackupSuite) TestIndexesAndUDFs() {
	records := s.seedRecords(setName, 30)
	s.seedIndex()
	s.seedUDF()

	dir, stats := s.backupToDir(newBackupConfig())

	contents := s.readBackupDir(dir)
	s.assertBackupHolds(contents, records)
	s.assertSeededIndex(contents)
	s.assertSeededUDF(contents)
	s.assertStatsMatch(stats, contents)
}

// TestNoRecords backs up with NoRecords set and checks that the backup holds the
// secondary index and the UDF but no record.
func (s *ScanBackupSuite) TestNoRecords() {
	s.seedRecords(setName, 30)
	s.seedIndex()
	s.seedUDF()

	cfg := newBackupConfig()
	cfg.NoRecords = true

	dir, stats := s.backupToDir(cfg)

	contents := s.readBackupDir(dir)
	s.assertBackupHolds(contents, nil)
	s.assertSeededIndex(contents)
	s.assertSeededUDF(contents)
	s.assertStatsMatch(stats, contents)
}

// TestNoIndexesNoUDFs backs up with NoIndexes and NoUDFs set and checks that the
// backup holds every record but neither the secondary index nor the UDF.
func (s *ScanBackupSuite) TestNoIndexesNoUDFs() {
	records := s.seedRecords(setName, 30)
	s.seedIndex()
	s.seedUDF()

	cfg := newBackupConfig()
	cfg.NoIndexes = true
	cfg.NoUDFs = true

	dir, stats := s.backupToDir(cfg)

	contents := s.readBackupDir(dir)
	s.assertBackupHolds(contents, records)
	s.Empty(contents.sindexes, "secondary indexes in the backup")
	s.Empty(contents.udfs, "UDFs in the backup")
	s.assertStatsMatch(stats, contents)
}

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
	"strconv"

	infomodels "github.com/aerospike/backup-go/pkg/asinfo/models"
)

// multiNodeRecords is the number of records TestMultiNodeStatus seeds, and
// changedRecords the number it updates while the backup's change stream runs.
const (
	multiNodeRecords = 1000
	changedRecords   = 100
)

// TestMultiNodeStatus is SB-26: on several nodes, GetBackupStatus and GetRestoreStatus
// combine every node's row into one: one state, and the counts summed across nodes.
//
// The test updates records while a strict backup's change stream runs, so the backup
// holds change records. Every node of a cold restore reads the whole change stream and
// filters out the records of other nodes' partitions: FilteredNotOurs counts them, so
// it is the change records times the other nodes, and Total less FilteredNotOurs is
// what the backup holds. A record updated after the base round read it is applied
// twice, from both copies, so Applied is exact only up to the updates.
func (s *MultiNodeServerSuite) TestMultiNodeStatus() {
	records := s.seedRecordsIn(serverNamespace, setName, multiNodeRecords)

	backupID := s.startBackup(s.backupRequest(infomodels.BackupPolicyStrict))
	changing := s.pollBackup(backupID, serverJobTimeout, func(status *infomodels.ResponseBackupState) bool {
		return status.ChangeStreamActive || backupEnded(status.State)
	})
	s.Require().True(changing.ChangeStreamActive, "the backup ended before its change stream ran")

	want := s.updateRecords(records, changedRecords)

	backup := s.waitBackupEnded(backupID)
	s.Require().Equal(infomodels.BackupStateComplete, backup.State)
	s.Require().Positive(backup.RecsChangeIncr, "no update reached the change stream")

	rows := s.nodeRows("backup-status:job-id=" + backupID)
	for node, row := range rows {
		s.Equal(string(infomodels.BackupStateComplete), row["state"], node)
		s.Positive(rowCount(row, "recs_base"), "node %s backed up no record", node)
	}

	s.EqualValues(multiNodeRecords, backup.RecsBase)
	s.Equal(sumOf(rows, "recs_backed_up"), backup.RecsBackedUp)
	s.Equal(sumOf(rows, "recs_base"), backup.RecsBase)
	s.Equal(sumOf(rows, "recs_change_incr"), backup.RecsChangeIncr)
	s.Equal(sumOf(rows, "bytes_backed_up"), backup.BytesBackedUp)
	s.EqualValues(partitionCount, backup.PartitionsOwned)
	s.Equal(sumOf(rows, "partitions_owned"), uint64(backup.PartitionsOwned))

	// SB-29 with change records: the updates made while the change stream ran.
	stats := s.assertStrictStatistics(backupID, backup)
	s.EqualValues(multiNodeRecords, stats.RecordCount, "the records seeded")
	s.Positive(stats.ChangeRecordCount, "the updates while the change stream ran")

	restore, _ := s.restore(s.restoreRequest(infomodels.RestorePolicyStrict, backupID))

	s.assertNamespaceHolds(setName, want)

	rows = s.nodeRows("restore-status:job-id=" + restore.JobID)
	for node, row := range rows {
		s.Equal(string(infomodels.RestoreStateComplete), row["state"], node)
		s.Positive(rowCount(row, "applied"), "node %s applied no record", node)
	}

	s.Equal(sumOf(rows, "total"), restore.Total)
	s.Equal(sumOf(rows, "applied"), restore.Applied)
	s.Equal(sumOf(rows, "filtered"), restore.Filtered)
	s.Equal(sumOf(rows, "filtered_not_ours"), restore.FilteredNotOurs)

	// A record updated after the base round read it is applied again from its change
	// copy, so Applied is exact only up to the updates.
	s.GreaterOrEqual(restore.Applied, uint64(multiNodeRecords))
	s.LessOrEqual(restore.Applied, uint64(multiNodeRecords+changedRecords))
	s.Equal(backup.RecsChangeIncr*(multiNodeCount-1), restore.FilteredNotOurs)
	s.Equal(backup.RecsBackedUp, restore.Total-restore.FilteredNotOurs, "ABS's records read")
}

// nodeRows sends the status command cmd of one job to every node and returns the job's
// row of each, by node name. It requires every node to report it.
func (s *ServerClusterSuite) nodeRows(cmd string) map[string]map[string]string {
	s.T().Helper()

	rows := make(map[string]map[string]string)

	for node, answer := range s.infoAll(cmd) {
		parsed := statusRows(answer)
		s.Require().Len(parsed, 1, "node %s: %s", node, answer)

		for _, row := range parsed {
			rows[node] = row
		}
	}

	return rows
}

// sumOf sums the count field of every row.
func sumOf(rows map[string]map[string]string, field string) uint64 {
	var sum uint64
	for _, row := range rows {
		sum += rowCount(row, field)
	}

	return sum
}

// rowCount reads the count field of row, 0 when it is missing.
func rowCount(row map[string]string, field string) uint64 {
	n, _ := strconv.ParseUint(row[field], 10, 64)

	return n
}

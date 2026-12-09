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
	"path"

	"github.com/aerospike/backup-go/pkg/asinfo"
	infomodels "github.com/aerospike/backup-go/pkg/asinfo/models"
	"github.com/aerospike/backup-go/pkg/server/lister"
	listermodels "github.com/aerospike/backup-go/pkg/server/lister/models"
)

// slowBackupRPS makes a backup of progressRecords run for about 40 s, long enough to
// abort it while it runs. The server needs at least 5 records per second per worker.
const slowBackupRPS = 50

// TestBackupServerFailure is SB-11: a backup the server cannot carry out ends as
// ABORTED with AbortOrigin server and a non-empty ErrorReason, which the status passes
// on as the node reports it. Two triggers: a bucket that does not exist, and a profile
// whose keys the storage rejects. The second also shows the node reads the profile the
// request names: the other profiles of its credentials file hold good keys. It also
// runs SB-33: the node reports FAILED first, with no finish time, and the job goes on
// to ABORTED. The wording of the reason is the server's and is not pinned.
func (s *ServerBackupSuite) TestBackupServerFailure() {
	s.seedRecordsIn(serverNamespace, setName, 10)

	s.Run("missing bucket", func() {
		request := s.backupRequest(infomodels.BackupPolicyFuzzy)
		request.Bucket = "backup-go-e2e-missing"
		s.assertServerAbort(request)
	})

	s.Run("wrong profile", func() {
		request := s.backupRequest(infomodels.BackupPolicyFuzzy)
		request.Profile = s3WrongProfile
		s.assertServerAbort(request)
	})
}

// assertServerAbort starts request and requires the backup to end ABORTED by the
// server, with the reason the node reports.
func (s *ServerBackupSuite) assertServerAbort(request *infomodels.RequestBackup) {
	s.T().Helper()

	jobID := s.startBackup(request)

	var states []infomodels.BackupState

	status := s.pollBackupEvery(jobID, serverJobTimeout, failedPollInterval,
		func(status *infomodels.ResponseBackupState) bool {
			if len(states) == 0 || states[len(states)-1] != status.State {
				states = append(states, status.State)
			}

			if status.State == infomodels.BackupStateFailed {
				s.Zero(status.FinishTime, "SB-33: a FAILED backup has a finish time")
			}

			return backupEnded(status.State)
		})
	s.T().Logf("states: %v", states)

	s.Contains(states, infomodels.BackupStateFailed, "SB-33: the node never reported FAILED")
	s.Equal(infomodels.BackupStateAborted, status.State)

	if status.AbortOrigin == "" {
		s.T().Logf("ABORTED read with no abort origin; the node reports: %s", s.info("backup-status:job-id="+jobID))
	}

	// Read early, ABORTED can come before its origin: the origin and the reason are
	// read once the job has its finish time.
	status = s.waitBackupFinishTime(jobID)
	s.Equal(infomodels.BackupStateAborted, status.State)
	s.Equal(infomodels.AbortOriginServer, status.AbortOrigin)
	s.Require().NotEmpty(status.ErrorReason)
	s.Contains(s.info("backup-status:job-id="+jobID), status.ErrorReason, "the reason as the node reports it")
	s.T().Logf("reason: %s", status.ErrorReason)
}

// TestAbortBackup is SB-12: AbortBackup on a running backup ends it as ABORTED with
// AbortOrigin operator, and the job then reports its finish time.
func (s *ServerBackupSuite) TestAbortBackup() {
	jobID := s.abortRunningBackup()

	status := s.waitBackupFinishTime(jobID)
	s.Equal(infomodels.BackupStateAborted, status.State)
	s.Equal(infomodels.AbortOriginOperator, status.AbortOrigin)
	s.False(status.FinishTime.Before(status.StartTime))
}

// abortRunningBackup starts a slowed fuzzy backup, aborts it with AbortBackup once its
// base scan runs, waits until it has ended, and returns its job id.
func (s *ServerBackupSuite) abortRunningBackup() string {
	s.T().Helper()

	s.seedRecordsIn(serverNamespace, setName, progressRecords)

	request := s.backupRequest(infomodels.BackupPolicyFuzzy)
	request.BackupRPS = slowBackupRPS
	request.BackupWorkerThreads = 1

	jobID := s.startBackup(request)

	running := s.pollBackup(jobID, serverJobTimeout, func(status *infomodels.ResponseBackupState) bool {
		return status.State == infomodels.BackupStateBaseScanActive || backupEnded(status.State)
	})
	s.Require().Equal(infomodels.BackupStateBaseScanActive, running.State, "the backup ended before the abort")

	s.Require().NoError(s.serverInfo().AbortBackup(s.T().Context(), jobID))

	status := s.waitBackupEnded(jobID)
	s.Require().Equal(infomodels.BackupStateAborted, status.State)

	return jobID
}

// unfinishedJobID is the id of a backup folder TestListBackups writes without a
// metadata.json, as a backup the server has not finished leaves it.
const unfinishedJobID = "200101T000000-unfn"

// TestListBackups is SB-13: the lister lists the backups in a folder from their
// metadata.json: a complete one and an aborted one, sorted by id, each with its status.
// It skips a backup folder without metadata.json, for which GetMetadata returns
// ErrMetadataNotFound, and a folder whose name is not a job id, for which GetMetadata
// returns ErrInvalidBackupID. GetStatistics counts what the complete backup holds,
// and fails the same way for the unfinished one. IsJobID accepts the ids the
// server's jobs have and rejects other folder names.
func (s *ServerBackupSuite) TestListBackups() {
	const (
		otherFolder = "not-a-backup"
		listed      = 100
	)

	s.seedRecordsIn(serverNamespace, otherSetName, listed)
	s.seedIndexIn(serverNamespace)
	s.seedUDF()

	completeID, _ := s.backUp(s.backupRequest(infomodels.BackupPolicyFuzzy))
	abortedID := s.abortRunningBackup()
	// The aborted job writes its metadata.json when the server tears it down.
	s.waitBackupFinishTime(abortedID)

	s.Require().True(asinfo.IsJobID(unfinishedJobID))
	s.putObject(path.Join(s.storagePath(), unfinishedJobID, "ns", serverNamespace, "query-stream/data/p0/0.seg"),
		[]byte("records"))
	s.putObject(path.Join(s.storagePath(), otherFolder, "file"), []byte("other"))

	s.True(asinfo.IsJobID(completeID), completeID)
	s.True(asinfo.IsJobID(abortedID), abortedID)
	s.False(asinfo.IsJobID(otherFolder))

	backups, err := s.lister().FetchAllMetadata(s.T().Context())
	s.Require().NoError(err)

	ids := make([]string, 0, len(backups))
	for i := range backups {
		ids = append(ids, backups[i].BackupID)
	}

	want := []string{completeID, abortedID}
	if abortedID < completeID {
		want = []string{abortedID, completeID}
	}

	s.Require().Equal(want, ids, "backups listed")

	for i := range backups {
		b := &backups[i]
		s.Equal(serverNamespace, b.Namespace)

		switch b.BackupID {
		case completeID:
			s.Equal(listermodels.BackupStatusComplete, b.Status)
			s.Equal(listermodels.AchievedConsistencyFuzzy, b.AchievedConsistency)
		case abortedID:
			s.Equal(listermodels.BackupStatusAborted, b.Status)
			s.Empty(b.AchievedConsistency, "an aborted backup achieved no consistency")
		}

		s.Equal(listermodels.BackupPolicyFuzzy, b.BackupPolicy)
	}

	stats, err := s.lister().GetStatistics(s.T().Context(), completeID)
	s.Require().NoError(err)
	// No write overlaps the backup, so the base count is exact, and a fuzzy backup
	// has no incremental round or change stream.
	s.Equal(uint64(listed), stats.RecordCount)
	s.Zero(stats.IncrRecordCount)
	s.Zero(stats.ChangeRecordCount)
	s.Positive(stats.ByteCount)
	s.Positive(stats.FileCount)
	s.Equal(uint64(1), stats.IndexCount)
	s.Equal(uint64(1), stats.UDFCount)

	_, err = s.lister().GetMetadata(s.T().Context(), unfinishedJobID)
	s.Require().ErrorIs(err, lister.ErrMetadataNotFound)

	_, err = s.lister().GetStatistics(s.T().Context(), unfinishedJobID)
	s.Require().ErrorIs(err, lister.ErrMetadataNotFound)

	_, err = s.lister().GetMetadata(s.T().Context(), otherFolder)
	s.ErrorIs(err, lister.ErrInvalidBackupID)
}

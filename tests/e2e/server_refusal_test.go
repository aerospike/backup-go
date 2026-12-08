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
	"fmt"
	"time"

	"github.com/aerospike/aerospike-client-go/v8/types"
	"github.com/aerospike/backup-go/pkg/asinfo"
	infomodels "github.com/aerospike/backup-go/pkg/asinfo/models"
)

// unknownNamespace is a namespace the node does not have.
const unknownNamespace = "e2e_missing"

// TestStartRefusals is SB-22 and SB-23: a start the server refuses fails without
// ErrOutcomeUnknown, since the server answered, and asinfo.ResultCode reads the
// server's result code from the error.
//
// SB-23: a backup or restore of a namespace the node does not have is refused with
// INVALID_NAMESPACE. A strict restore into a namespace with truncate state is refused
// with FAIL_FORBIDDEN, and the error holds the server's text "holds truncate state",
// which ABS matches.
func (s *ServerBackupSuite) TestStartRefusals() {
	ctx := s.T().Context()
	info := s.serverInfo()

	s.seedRecordsIn(serverNamespace, setName, 10)
	backupID, _ := s.backUp(s.backupRequest(infomodels.BackupPolicyFuzzy))

	s.Run("backup of an unknown namespace", func() {
		request := s.backupRequest(infomodels.BackupPolicyFuzzy)
		request.Namespace = unknownNamespace

		_, err := info.StartBackup(ctx, request)
		s.assertRefused(err, types.INVALID_NAMESPACE)
	})

	s.Run("restore into an unknown namespace", func() {
		request := s.restoreRequest(infomodels.RestorePolicyFuzzy, backupID)
		request.Namespace = unknownNamespace

		_, err := info.StartRestore(ctx, request)
		s.assertRefused(err, types.INVALID_NAMESPACE)
	})

	s.Run("strict restore into a namespace with truncate state", func() {
		s.truncate(serverNamespace)
		s.T().Cleanup(func() {
			s.Equal("ok", s.info("truncate-namespace-undo:namespace="+serverNamespace))
		})

		_, err := info.StartRestore(ctx, s.restoreRequest(infomodels.RestorePolicyStrict, backupID))
		s.assertRefused(err, types.FAIL_FORBIDDEN)
		s.ErrorContains(err, "holds truncate state")
	})
}

// assertRefused checks that err is the server refusing a start with code.
func (s *ServerBackupSuite) assertRefused(err error, code types.ResultCode) {
	s.T().Helper()

	s.Require().Error(err)
	s.Require().NotErrorIs(err, asinfo.ErrOutcomeUnknown, "the server answered")

	got, ok := asinfo.ResultCode(err)
	s.True(ok, "no result code in %v", err)
	s.Equal(code, got, "%v", err)
}

// TestBackupAlreadyRunning is SB-24: a fuzzy backup started while another fuzzy backup
// of the same namespace runs is accepted, and both complete with every record. The
// first, slowed with BackupRPS, is still running when the second ends.
func (s *ServerBackupSuite) TestBackupAlreadyRunning() {
	// At slowBackupRPS the first backup runs for about 10 s. With 200 records, about
	// 4 s, the whole test took 5.5 to 6.1 s in ten 8-shard runs, which left the overlap
	// a thin margin.
	const records = 500

	s.seedRecordsIn(serverNamespace, setName, records)

	slow := s.backupRequest(infomodels.BackupPolicyFuzzy)
	slow.BackupRPS = slowBackupRPS
	slow.BackupWorkerThreads = 1

	first := s.startBackup(slow)
	running := s.pollBackup(first, serverJobTimeout, func(status *infomodels.ResponseBackupState) bool {
		return status.State == infomodels.BackupStateBaseScanActive || backupEnded(status.State)
	})
	s.Require().Equal(infomodels.BackupStateBaseScanActive, running.State, "the first backup ended too soon")

	secondStart := time.Now()
	second, secondStatus := s.backUp(s.backupRequest(infomodels.BackupPolicyFuzzy))
	s.T().Logf("the second backup took %s", time.Since(secondStart))
	s.NotEqual(first, second)
	s.EqualValues(records, secondStatus.RecsBackedUp)

	overlapping, err := s.serverInfo().GetBackupStatus(s.T().Context(), first)
	s.Require().NoError(err)
	s.Falsef(backupEnded(overlapping.State), "the first backup ended (%s) before the second did, so they did not overlap",
		overlapping.State)

	firstStatus := s.waitBackupEnded(first)
	s.Equal(infomodels.BackupStateComplete, firstStatus.State)
	s.EqualValues(records, firstStatus.RecsBackedUp)
}

// TestAbortEndedOrUnknownJob is SB-25: the server answers an abort the same whether the
// job has ended or was never started, so AbortBackup and AbortRestore return nil, and
// the job status tells the cases apart. An ended job keeps the state it ended in. For a
// job id the server does not know, the status fails with ErrNotFound.
//
// The server remembers the abort of a backup it does not know, and refuses a start
// that arrives later with that id. It does not remember the abort of an unknown
// restore: a later start with that id runs. ABS aborts a job whose start had an
// unknown outcome, which keeps a late backup start from running but not a late
// restore start.
func (s *ServerBackupSuite) TestAbortEndedOrUnknownJob() {
	ctx := s.T().Context()
	info := s.serverInfo()

	s.seedRecordsIn(serverNamespace, setName, 10)
	backupID, _ := s.backUp(s.backupRequest(infomodels.BackupPolicyFuzzy))

	s.Run("ended backup", func() {
		s.Require().NoError(info.AbortBackup(ctx, backupID))

		status, err := info.GetBackupStatus(ctx, backupID)
		s.Require().NoError(err)
		s.Equal(infomodels.BackupStateComplete, status.State)
		s.Empty(status.AbortOrigin)
	})

	s.Run("ended restore", func() {
		restoreID, err := info.StartRestore(ctx, s.restoreRequest(infomodels.RestorePolicyFuzzy, backupID))
		s.Require().NoError(err)
		s.pollRestore(serverNamespace, restoreID, func(status *infomodels.ResponseRestoreState) bool {
			return status.State == infomodels.RestoreStateComplete
		})

		s.Require().NoError(info.AbortRestore(ctx, serverNamespace, restoreID))

		status, err := info.GetRestoreStatus(ctx, serverNamespace, restoreID)
		s.Require().NoError(err)
		s.Equal(infomodels.RestoreStateComplete, status.State)
		s.Empty(status.AbortOrigin)
	})

	s.Run("unknown backup", func() {
		jobID := unknownJobID("abk1")
		s.Require().NoError(info.AbortBackup(ctx, jobID))

		_, err := info.GetBackupStatus(ctx, jobID)
		s.Require().ErrorIs(err, asinfo.ErrNotFound)

		// The start of a backup whose abort arrived first is refused.
		answer := s.info(fmt.Sprintf("backup:namespace=%s;job-id=%s;%s;backup-policy=fuzzy",
			serverNamespace, jobID, s.storageParams()))
		s.Contains(answer, "ERROR:22:", answer)
	})

	s.Run("unknown restore", func() {
		jobID := unknownJobID("abr1")
		s.Require().NoError(info.AbortRestore(ctx, serverNamespace, jobID))

		_, err := info.GetRestoreStatus(ctx, serverNamespace, jobID)
		s.Require().ErrorIs(err, asinfo.ErrNotFound)

		// Unlike a backup, the server does not remember the abort of a restore it does
		// not know: a start that arrives later with that id runs.
		s.info(fmt.Sprintf("restore:namespace=%s;job-id=%s;backup-ids=%s;%s;restore-policy=fuzzy",
			serverNamespace, jobID, backupID, s.storageParams()))

		var status *infomodels.ResponseRestoreState

		ran := s.eventually(serverJobTimeout, pollInterval, func() bool {
			status, err = info.GetRestoreStatus(ctx, serverNamespace, jobID)

			return err == nil && status.State == infomodels.RestoreStateComplete
		})
		s.True(ran, "the restore started after its abort did not complete: %v", err)
	})
}

// unknownJobID returns a job id of the current time that no job has, with salt as its
// last four characters.
func unknownJobID(salt string) string {
	return time.Now().UTC().Format("060102T150405") + "-" + salt
}

// storageParams returns the storage parameters of an info command to start a job in
// the test's folder, as the library builds them.
func (s *ServerClusterSuite) storageParams() string {
	common := s.requestCommon()

	return fmt.Sprintf("object-storage-type=%s;path=%s;s3-bucket=%s;s3-region=%s;s3-profile=%s;s3-endpoint=%s",
		common.Storage, common.Path, common.Bucket, common.Region, common.Profile, common.Endpoint)
}

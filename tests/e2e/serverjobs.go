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
	"strings"
	"time"

	"github.com/aerospike/backup-go"
	infomodels "github.com/aerospike/backup-go/pkg/asinfo/models"
	"github.com/aerospike/backup-go/pkg/server/lister"
)

// serverInfo is the library's server-side backup API, the one under test.
func (s *ServerClusterSuite) serverInfo() backup.ServerBackupInfo {
	return s.backupClient.InfoClient()
}

// storagePath is the folder of the running test method in the bucket: the tests
// share the bucket, and each sees only the backups it made. Subtests of one method
// share its folder, so a backup taken in one is restored in another.
func (s *ServerClusterSuite) storagePath() string {
	runner, method, _ := strings.Cut(s.T().Name(), "/")
	method, _, _ = strings.Cut(method, "/")

	return runner + "-" + method
}

// requestCommon returns the fields every request shares: serverNamespace, stored in
// the test's folder of the MinIO bucket.
func (s *ServerClusterSuite) requestCommon() infomodels.RequestCommon {
	return infomodels.RequestCommon{
		Namespace: serverNamespace,
		Storage:   infomodels.StorageTypeAWSS3,
		Path:      s.storagePath(),
		Bucket:    s3Bucket,
		Region:    s3Region,
		Profile:   s3Profile,
		Endpoint:  s.s3Endpoint,
	}
}

// backupRequest returns a request to back up serverNamespace with policy, and
// nothing else set.
func (s *ServerClusterSuite) backupRequest(policy infomodels.BackupPolicy) *infomodels.RequestBackup {
	return &infomodels.RequestBackup{
		RequestCommon: s.requestCommon(),
		Policy:        policy,
	}
}

// startBackup starts request and returns the job id.
func (s *ServerClusterSuite) startBackup(request *infomodels.RequestBackup) string {
	s.T().Helper()

	jobID, err := s.serverInfo().StartBackup(s.T().Context(), request)
	s.Require().NoError(err)

	return jobID
}

// backUp runs request to the end, requires it to complete, and returns the job id
// and its last status.
func (s *ServerClusterSuite) backUp(request *infomodels.RequestBackup) (string, *infomodels.ResponseBackupState) {
	s.T().Helper()

	jobID := s.startBackup(request)
	status := s.waitBackupEnded(jobID)
	s.Require().Equalf(infomodels.BackupStateComplete, status.State,
		"backup %s ended %s: %s %s", jobID, status.State, status.AbortOrigin, status.ErrorReason)

	return jobID, status
}

// waitBackupEnded polls the backup jobID until it ends, and returns its last status.
func (s *ServerClusterSuite) waitBackupEnded(jobID string) *infomodels.ResponseBackupState {
	s.T().Helper()

	return s.pollBackup(jobID, serverJobTimeout, func(status *infomodels.ResponseBackupState) bool {
		return backupEnded(status.State)
	})
}

// pollBackup polls the backup jobID every pollInterval until done accepts its status,
// for at most timeout, and returns that status.
func (s *ServerClusterSuite) pollBackup(jobID string, timeout time.Duration,
	done func(*infomodels.ResponseBackupState) bool,
) *infomodels.ResponseBackupState {
	s.T().Helper()

	return s.pollBackupEvery(jobID, timeout, pollInterval, done)
}

// pollBackupEvery is pollBackup with its own interval.
func (s *ServerClusterSuite) pollBackupEvery(jobID string, timeout, interval time.Duration,
	done func(*infomodels.ResponseBackupState) bool,
) *infomodels.ResponseBackupState {
	s.T().Helper()

	var (
		status *infomodels.ResponseBackupState
		err    error
	)

	ok := s.eventually(timeout, interval, func() bool {
		status, err = s.serverInfo().GetBackupStatus(s.T().Context(), jobID)
		s.Require().NoError(err)

		return done(status)
	})
	s.Require().Truef(ok, "backup %s: last state %s after %s; the node reports: %s",
		jobID, status.State, timeout, s.info("backup-status:job-id="+jobID))

	return status
}

// waitBackupFinishTime polls the ended backup jobID until its status reports a finish
// time, and returns that status. The server sets the finish time when it tears the
// job down, which is shortly after the job reports its end state.
func (s *ServerClusterSuite) waitBackupFinishTime(jobID string) *infomodels.ResponseBackupState {
	s.T().Helper()

	return s.pollBackup(jobID, finishTimeTimeout, func(status *infomodels.ResponseBackupState) bool {
		return !status.FinishTime.IsZero()
	})
}

// backupEnded reports whether state is one a backup job ends in. FAILED is not: it
// means a node failed, and the job goes on to ABORTED once the principal aborts it on
// every node, or still to COMPLETE if it can commit anyway.
func backupEnded(state infomodels.BackupState) bool {
	return slices.Contains([]infomodels.BackupState{
		infomodels.BackupStateComplete, infomodels.BackupStateAborted,
	}, state)
}

// lister returns the library's lister of the backups in the test's folder.
func (s *ServerClusterSuite) lister() *lister.Lister {
	return lister.NewLister(s.s3, s3Bucket, s.storagePath())
}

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
	as "github.com/aerospike/aerospike-client-go/v8"
	"github.com/aerospike/backup-go/pkg/asinfo"
	infomodels "github.com/aerospike/backup-go/pkg/asinfo/models"
	listermodels "github.com/aerospike/backup-go/pkg/server/lister/models"
)

// TestBackupComplete is SB-1: a fuzzy backup started with StartBackup runs to
// COMPLETE. The job id passes IsJobID; the status reports the policy and the
// consistency achieved, every record seeded backed up exactly once, bytes written, no
// read failure, and no error or abort origin. It reports a start time at once and a
// finish time, not before it, once the server has torn the job down: that comes
// shortly after the COMPLETE state, so a caller must not expect both together. The
// lister reads the backup's metadata.json as complete.
func (s *ServerBackupSuite) TestBackupComplete() {
	records := s.seedRecordsIn(serverNamespace, setName, 50)

	jobID, status := s.backUp(s.backupRequest(infomodels.BackupPolicyFuzzy))

	s.True(asinfo.IsJobID(jobID), "job id %q", jobID)
	s.Equal(jobID, status.JobID)
	s.Equal(serverNamespace, status.Namespace)
	s.Equal(infomodels.BackupStateComplete, status.State)
	s.Equal(infomodels.BackupPolicyFuzzy, status.Policy)
	s.Equal(infomodels.ConsistencyFuzzy, status.AchievedConsistency)
	s.Equal(uint64(len(records)), status.RecsBackedUp)
	s.Positive(status.BytesBackedUp)
	s.Zero(status.RecsReadFailed)
	s.False(status.StartTime.IsZero())
	s.Empty(status.ErrorReason)
	s.Empty(status.AbortOrigin)

	s.assertFinishedAfterStart(jobID)
	s.assertMetadata(jobID, listermodels.AchievedConsistencyFuzzy)
}

// TestBackupCompleteStrict is SB-2: the same as SB-1 with the strict policy. The
// incremental scan may read a record a second time, so the record count is a lower
// bound, not exact.
func (s *ServerBackupSuite) TestBackupCompleteStrict() {
	records := s.seedRecordsIn(serverNamespace, setName, 50)

	jobID, status := s.backUp(s.backupRequest(infomodels.BackupPolicyStrict))

	s.True(asinfo.IsJobID(jobID), "job id %q", jobID)
	s.Equal(infomodels.BackupStateComplete, status.State)
	s.Equal(infomodels.BackupPolicyStrict, status.Policy)
	s.Equal(infomodels.ConsistencyStrict, status.AchievedConsistency)
	s.GreaterOrEqual(status.RecsBackedUp, uint64(len(records)))
	s.Positive(status.BytesBackedUp)
	s.Zero(status.RecsReadFailed)
	s.Empty(status.ErrorReason)
	s.Empty(status.AbortOrigin)

	s.assertFinishedAfterStart(jobID)
	s.assertMetadata(jobID, listermodels.AchievedConsistencyStrict)
}

// assertFinishedAfterStart waits for the ended backup jobID to report its finish time,
// and checks that it is not before the start time and the state did not change.
func (s *ServerBackupSuite) assertFinishedAfterStart(jobID string) {
	s.T().Helper()

	status := s.waitBackupFinishTime(jobID)
	s.Equal(infomodels.BackupStateComplete, status.State)
	s.False(status.FinishTime.Before(status.StartTime), "finished %s before it started %s",
		status.FinishTime, status.StartTime)
}

// assertMetadata checks that the lister reads the backup jobID of serverNamespace as a
// complete full backup that achieved consistency.
func (s *ServerBackupSuite) assertMetadata(jobID string, consistency listermodels.AchievedConsistency) {
	s.T().Helper()

	metadata, err := s.lister().GetMetadata(s.T().Context(), jobID)
	s.Require().NoError(err)

	s.Equal(jobID, metadata.BackupID)
	s.Equal(serverNamespace, metadata.Namespace)
	s.Equal(listermodels.BackupStatusComplete, metadata.Status)
	s.Equal(listermodels.BackupTypeFull, metadata.BackupType)
	s.Equal(consistency, metadata.AchievedConsistency)
}

// TestBackupSettingsEcho is SB-3: every non-zero backup setting a request carries is
// echoed in the job's status, where ABS reads it back to prove the setting reached
// the server. The values differ from the server defaults. BackupS3ThroughputTargetGbps
// is not covered: the status has no field for it.
func (s *ServerBackupSuite) TestBackupSettingsEcho() {
	const (
		rps           = 2000
		workerThreads = 4
		uploadThreads = 2
	)

	s.seedRecordsIn(serverNamespace, setName, 20)

	request := s.backupRequest(infomodels.BackupPolicyFuzzy)
	request.BackupRPS = rps
	request.BackupWorkerThreads = workerThreads
	request.BackupUploadThreads = uploadThreads

	_, status := s.backUp(request)

	s.Equal(uint32(rps), status.BackupRPS)
	s.Equal(uint32(workerThreads), status.BackupWorkerThreads)
	s.Equal(uint32(uploadThreads), status.BackupUploadThreads)
	s.Equal(infomodels.BackupPolicyFuzzy, status.Policy)
}

// TestRequestOmitsUnsetFields is SB-4 end to end: a backup request and a restore
// request that set only what the server cannot do without are accepted and complete
// with the server's defaults. That is the namespace, the storage type, the bucket, the
// region (the server refuses an S3 request without one, "missing 's3-region'", which a
// subtest checks) and,
// for MinIO, the endpoint. With no path the backup goes to the root of the bucket, and
// with no profile the node reads the default profile. Both default to the strict policy: the restore clears the namespace, so a
// record written after the backup is gone. That the command leaves each unset field
// out is pinned by TestInfoCommands_UnsetFieldsOmitted in pkg/asinfo.
func (s *ServerBackupSuite) TestRequestOmitsUnsetFields() {
	records := s.seedRecordsIn(serverNamespace, setName, 20)

	common := infomodels.RequestCommon{
		Namespace: serverNamespace,
		Storage:   infomodels.StorageTypeAWSS3,
		Bucket:    s3Bucket,
		Region:    s3Region,
		Endpoint:  s.s3Endpoint,
	}

	jobID, status := s.backUp(&infomodels.RequestBackup{RequestCommon: common})

	s.Equal(infomodels.BackupPolicyStrict, status.Policy)
	s.Equal(infomodels.ConsistencyStrict, status.AchievedConsistency)
	s.GreaterOrEqual(status.RecsBackedUp, uint64(len(records)))
	s.NotEmpty(s.objectKeys(jobID+"/"), "no backup %s at the root of the bucket", jobID)

	s.putRecord(otherSetName, 0, as.BinMap{binID: int64(0)})

	restored, _ := s.restore(&infomodels.RequestRestore{RequestCommon: common, BackupIDs: jobID})

	s.Equal(infomodels.RestoreKindCold, restored.Kind, "the default policy, strict, restores cold")
	s.EqualValues(len(records), restored.Applied)
	s.assertNamespaceHolds(setName, records)
	s.assertNamespaceHolds(otherSetName, nil)

	s.Run("no region", func() {
		noRegion := common
		noRegion.Region = ""

		_, err := s.serverInfo().StartBackup(s.T().Context(), &infomodels.RequestBackup{RequestCommon: noRegion})
		s.Require().Error(err)
		s.Contains(err.Error(), "missing 's3-region'")
	})
}

// TestBackupBestEffortFallback is SB-28: a best-effort backup whose filter expression
// reads the clock commits from its base scan as fuzzy, since no strict cut holds such a
// filter, and says why in FallbackReason, in its status and in its metadata. The
// metadata has no checkpoint, and a BaseScanEndMs within the job's run. Both clock
// filters are tested: the time since the record's update and its TTL. ABS reports the
// consistency a backup achieved and the reason it fell back.
func (s *ServerBackupSuite) TestBackupBestEffortFallback() {
	s.seedRecordsIn(serverNamespace, setName, 10)

	// Every record matches either: the expressions only have to read the clock. A
	// record that never expires has a TTL of -1.
	filters := []struct {
		name string
		exp  *as.Expression
	}{
		{name: "since update", exp: as.ExpGreaterEq(as.ExpSinceUpdate(), as.ExpIntVal(0))},
		{name: "TTL", exp: as.ExpGreaterEq(as.ExpTTL(), as.ExpIntVal(-1))},
	}

	for _, f := range filters {
		s.Run(f.name, func() {
			filter, expErr := f.exp.Base64()
			s.Require().NoError(expErr)

			request := s.backupRequest(infomodels.BackupPolicyBestEffort)
			request.FilterExp = filter

			jobID, status := s.backUp(request)

			s.Equal(infomodels.BackupPolicyBestEffort, status.Policy)
			s.Equal(infomodels.ConsistencyFuzzy, status.AchievedConsistency)
			s.NotEmpty(status.FallbackReason)
			s.EqualValues(10, status.RecsBackedUp)

			meta, err := s.lister().GetMetadata(s.T().Context(), jobID)
			s.Require().NoError(err)

			s.Equal(listermodels.BackupPolicyBestEffort, meta.BackupPolicy)
			s.Equal(listermodels.AchievedConsistencyFuzzy, meta.AchievedConsistency)
			s.Equal(status.FallbackReason, meta.FallbackReason)
			s.Zero(meta.CheckpointMs, "a fuzzy backup has no checkpoint")

			finished := s.waitBackupFinishTime(jobID).FinishTime
			scanEnd := citrusleafTime(meta.BaseScanEndMs)
			s.False(scanEnd.Before(status.StartTime), "base scan end %s before the start %s", scanEnd, status.StartTime)
			s.False(scanEnd.After(finished), "base scan end %s after the finish %s", scanEnd, finished)
		})
	}
}

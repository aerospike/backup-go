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
	infomodels "github.com/aerospike/backup-go/pkg/asinfo/models"
)

// progressRecords and progressRPS make a job run for about progressRecords /
// progressRPS seconds, long enough to sample it many times while it runs.
const (
	progressRecords = 2000
	progressRPS     = 200
)

// TestRunningJobProgress is SB-27: a running job reports progress that only moves
// forward. A fuzzy backup slowed with BackupRPS is sampled until it ends: ProgressPct
// stays within 0..100 and never falls, RecsBackedUp and BytesBackedUp never fall,
// RecsReadFailed stays 0, and at COMPLETE ProgressPct is 100 and RecsBackedUp is every
// record. A fuzzy restore of that backup slowed with RestoreRPS is sampled the same
// way: ProgressPct stays within 0..100 and never falls, Applied never falls, and at
// COMPLETE ProgressPct is 100 and Applied is every record. ABS's
// running-job state and TestServerProgress read these fields.
//
// While each job runs, its progress takes at least two values strictly between 0 and
// 100, and RecsPerSec is positive and at most twice the rate limit. A backup's
// BytesInPerSec is positive too.
//
// One node only: the server's percentage may fall when a node joins or leaves the
// cluster, which is not covered here.
func (s *ServerBackupSuite) TestRunningJobProgress() {
	records := s.seedRecordsIn(serverNamespace, setName, progressRecords)

	request := s.backupRequest(infomodels.BackupPolicyFuzzy)
	request.BackupRPS = progressRPS
	request.BackupWorkerThreads = 1

	jobID := s.startBackup(request)

	var samples []*infomodels.ResponseBackupState

	final := s.pollBackup(jobID, serverJobTimeout, func(status *infomodels.ResponseBackupState) bool {
		samples = append(samples, status)

		return backupEnded(status.State)
	})

	s.Require().Equal(infomodels.BackupStateComplete, final.State, final.ErrorReason)
	s.Require().GreaterOrEqual(runningBackupSamples(samples), 3, "samples taken while the backup ran")

	for i, status := range samples {
		s.Require().GreaterOrEqual(status.ProgressPct, 0.0, "sample %d", i)
		s.Require().LessOrEqual(status.ProgressPct, 100.0, "sample %d", i)
		s.Require().Zero(status.RecsReadFailed, "sample %d", i)

		if i == 0 {
			continue
		}

		prev := samples[i-1]
		s.Require().GreaterOrEqual(status.ProgressPct, prev.ProgressPct, "progress fell at sample %d", i)
		s.Require().GreaterOrEqual(status.RecsBackedUp, prev.RecsBackedUp, "records fell at sample %d", i)
		s.Require().GreaterOrEqual(status.BytesBackedUp, prev.BytesBackedUp, "bytes fell at sample %d", i)
	}

	s.InDelta(100.0, final.ProgressPct, 0.001)
	s.Equal(uint64(len(records)), final.RecsBackedUp)

	var running []float64

	var maxRecsPerSec, maxBytesInPerSec, maxBytesOutPerSec uint64

	for _, status := range samples {
		if backupEnded(status.State) {
			continue
		}

		running = append(running, status.ProgressPct)
		maxRecsPerSec = max(maxRecsPerSec, status.RecsPerSec)
		maxBytesInPerSec = max(maxBytesInPerSec, status.BytesInPerSec)
		maxBytesOutPerSec = max(maxBytesOutPerSec, status.BytesOutPerSec)
	}

	s.assertProgressMoves(running, "backup")
	s.Positive(maxRecsPerSec, "RecsPerSec while the backup ran")
	s.LessOrEqual(maxRecsPerSec, uint64(2*progressRPS), "RecsPerSec above twice BackupRPS")
	s.Positive(maxBytesInPerSec, "BytesInPerSec while the backup ran")
	s.T().Logf("backup: max BytesOutPerSec %d while running", maxBytesOutPerSec)

	s.emptyNamespace(serverNamespace)

	restoreRequest := s.restoreRequest(infomodels.RestorePolicyFuzzy, jobID)
	restoreRequest.RestoreRPS = progressRPS

	restored, seen := s.restore(restoreRequest)

	s.Require().GreaterOrEqual(runningRestoreSamples(seen), 3, "samples taken while the restore ran")

	for i, status := range seen {
		s.Require().GreaterOrEqual(status.ProgressPct, 0.0, "sample %d", i)
		s.Require().LessOrEqual(status.ProgressPct, 100.0, "sample %d", i)

		if i == 0 {
			continue
		}

		prev := seen[i-1]
		s.Require().GreaterOrEqual(status.ProgressPct, prev.ProgressPct, "progress fell at sample %d", i)
		s.Require().GreaterOrEqual(status.Applied, prev.Applied, "applied fell at sample %d", i)
	}

	s.Equal(uint64(len(records)), restored.Applied)
	s.InDelta(100.0, restored.ProgressPct, 0.001, "restore progress at COMPLETE")

	var restoring []float64

	var maxApplyRate uint64

	for _, status := range seen {
		if status.State == infomodels.RestoreStateActive {
			restoring = append(restoring, status.ProgressPct)
			maxApplyRate = max(maxApplyRate, status.RecsPerSec)
		}
	}

	s.assertProgressMoves(restoring, "restore")
	s.Positive(maxApplyRate, "RecsPerSec while the restore ran")
	s.LessOrEqual(maxApplyRate, uint64(2*progressRPS), "RecsPerSec above twice RestoreRPS")
}

// assertProgressMoves requires the progress a job reported while it ran to pass
// through values strictly between 0 and 100, at least two of them, so it moves while
// the job runs rather than jumping from 0 to 100 at the end.
func (s *ServerBackupSuite) assertProgressMoves(running []float64, job string) {
	s.T().Helper()

	between := make(map[float64]bool)

	for _, pct := range running {
		if pct > 0 && pct < 100 {
			between[pct] = true
		}
	}

	s.GreaterOrEqualf(len(between), 2, "%s progress while running: %v", job, running)
}

// runningBackupSamples counts the samples taken before the backup ended.
func runningBackupSamples(samples []*infomodels.ResponseBackupState) int {
	n := 0

	for _, status := range samples {
		if !backupEnded(status.State) {
			n++
		}
	}

	return n
}

// runningRestoreSamples counts the samples taken while the restore was active.
func runningRestoreSamples(samples []*infomodels.ResponseRestoreState) int {
	n := 0

	for _, status := range samples {
		if status.State == infomodels.RestoreStateActive {
			n++
		}
	}

	return n
}

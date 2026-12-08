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
	"strings"

	infomodels "github.com/aerospike/backup-go/pkg/asinfo/models"
)

// restoreRequest returns a request to restore the backups backupIDs, oldest first,
// into serverNamespace with policy, and nothing else set.
//
//nolint:unparam // the strict restore tests, SB-14 on, are not written yet
func (s *ServerClusterSuite) restoreRequest(policy infomodels.RestorePolicy, backupIDs ...string,
) *infomodels.RequestRestore {
	return &infomodels.RequestRestore{
		RequestCommon: s.requestCommon(serverNamespace),
		BackupIDs:     strings.Join(backupIDs, ","),
		Policy:        policy,
	}
}

// restore runs request the way ABS does, and returns the job id and its last status:
// it polls the job, clears the namespace's storage when the job asks for it, and
// waits until the job is complete and the namespace is open. It requires the job to
// complete, and returns every status it read, in order.
//
//nolint:unparam // the restore tests that read the job id, SB-14 on, are not written yet
func (s *ServerClusterSuite) restore(request *infomodels.RequestRestore,
) (jobID string, final *infomodels.ResponseRestoreState, seen []*infomodels.ResponseRestoreState) {
	s.T().Helper()

	ctx := s.T().Context()

	jobID, err := s.serverInfo().StartRestore(ctx, request)
	s.Require().NoError(err)

	final = s.pollRestore(request.Namespace, jobID, func(status *infomodels.ResponseRestoreState) bool {
		seen = append(seen, status)

		s.Require().NotEqualf(infomodels.RestoreStateFailed, status.State, "restore %s: %s", jobID, status.ErrorReason)
		s.Require().NotEqualf(infomodels.RestoreStateAborted, status.State, "restore %s: %s", jobID, status.ErrorReason)

		if status.Clear == infomodels.ClearStateRequired {
			s.Require().NoError(s.serverInfo().ClearRestoreStorage(ctx, request.Namespace, jobID))

			return false
		}

		return status.State == infomodels.RestoreStateComplete && status.NsState == infomodels.NamespaceStateNone
	})

	return jobID, final, seen
}

// pollRestore polls the restore jobID of ns until done accepts its status, and
// returns that status.
func (s *ServerClusterSuite) pollRestore(ns, jobID string, done func(*infomodels.ResponseRestoreState) bool,
) *infomodels.ResponseRestoreState {
	s.T().Helper()

	var status *infomodels.ResponseRestoreState

	ok := s.eventually(serverJobTimeout, pollInterval, func() bool {
		var err error

		status, err = s.serverInfo().GetRestoreStatus(s.T().Context(), ns, jobID)
		s.Require().NoError(err)

		return done(status)
	})
	s.Require().Truef(ok, "restore %s: last state %s, namespace %s after %s; the node reports: %s",
		jobID, status.State, status.NsState, serverJobTimeout, s.info("restore-status:job-id="+jobID))

	return status
}

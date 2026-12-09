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
	"time"

	infomodels "github.com/aerospike/backup-go/pkg/asinfo/models"
)

// restoreRequest returns a request to restore the backups backupIDs, oldest first,
// into serverNamespace with policy, and nothing else set.
func (s *ServerClusterSuite) restoreRequest(policy infomodels.RestorePolicy, backupIDs ...string,
) *infomodels.RequestRestore {
	return &infomodels.RequestRestore{
		RequestCommon: s.requestCommon(),
		BackupIDs:     strings.Join(backupIDs, ","),
		Policy:        policy,
	}
}

// restore runs request the way ABS does, and returns its last status:
// it polls the job, clears the namespace's storage when the job asks for it, and
// waits until the job is complete and the namespace is open. It requires the job to
// complete, and returns every status it read, in order.
func (s *ServerClusterSuite) restore(request *infomodels.RequestRestore,
) (final *infomodels.ResponseRestoreState, seen []*infomodels.ResponseRestoreState) {
	s.T().Helper()

	ctx := s.T().Context()

	jobID, err := s.serverInfo().StartRestore(ctx, request)
	s.Require().NoError(err)

	final = s.pollRestore(request.Namespace, jobID, func(status *infomodels.ResponseRestoreState) bool {
		seen = append(seen, status)

		if status.Clear == infomodels.ClearStateRequired {
			s.Require().NoError(s.serverInfo().ClearRestoreStorage(ctx, request.Namespace, jobID))

			return false
		}

		if status.State == infomodels.RestoreStateComplete {
			return status.NsState == infomodels.NamespaceStateNone
		}

		return restoreEnded(status.State)
	})
	s.Require().Equalf(infomodels.RestoreStateComplete, final.State, "restore %s: %s", jobID, final.ErrorReason)

	return final, seen
}

// restoreEnded reports whether state is one a restore job ends in. FAILED is not: it
// lasts only until the principal aborts the job on every node, which ends it ABORTED.
func restoreEnded(state infomodels.RestoreState) bool {
	return state == infomodels.RestoreStateComplete || state == infomodels.RestoreStateAborted
}

// pollRestore polls the restore jobID of ns every pollInterval until done accepts its
// status, and returns that status.
func (s *ServerClusterSuite) pollRestore(ns, jobID string, done func(*infomodels.ResponseRestoreState) bool,
) *infomodels.ResponseRestoreState {
	s.T().Helper()

	return s.pollRestoreEvery(ns, jobID, pollInterval, done)
}

// pollRestoreEvery is pollRestore with its own interval.
func (s *ServerClusterSuite) pollRestoreEvery(ns, jobID string, interval time.Duration,
	done func(*infomodels.ResponseRestoreState) bool,
) *infomodels.ResponseRestoreState {
	s.T().Helper()

	var status *infomodels.ResponseRestoreState

	ok := s.eventually(serverJobTimeout, interval, func() bool {
		var err error

		status, err = s.serverInfo().GetRestoreStatus(s.T().Context(), ns, jobID)
		s.Require().NoError(err)

		return done(status)
	})
	s.Require().Truef(ok, "restore %s: last state %s, namespace %s after %s; the node reports: %s",
		jobID, status.State, status.NsState, serverJobTimeout, s.info("restore-status:job-id="+jobID))

	return status
}

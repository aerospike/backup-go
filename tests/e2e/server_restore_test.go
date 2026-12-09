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
	"math"
	"path"
	"strconv"
	"strings"
	"time"

	as "github.com/aerospike/aerospike-client-go/v8"
	"github.com/aerospike/aerospike-client-go/v8/types"
	infomodels "github.com/aerospike/backup-go/pkg/asinfo/models"
	listermodels "github.com/aerospike/backup-go/pkg/server/lister/models"
)

// restoreRecords is the number of records the restore tests seed.
const restoreRecords = 100

// TestRestoreStrict is SB-14 and SB-21: a strict restore of one backup into a
// namespace that still holds records leaves exactly the backup's data, so a record
// written after the backup is gone.
//
// SB-21: the namespace's storage is not empty, so the job reports Clear required. Once
// ClearRestoreStorage releases it, the same job completes and opens the namespace,
// the flow ABS runs.
//
// SB-14: the counters are exact. A strict backup holds a record once per round that
// read it, and the restore reads every copy: Total is the backup's RecsBackedUp,
// Applied is the records seeded, and Filtered is the other copies. FilteredNotOurs is
// 0 on one node.
func (s *ServerBackupSuite) TestRestoreStrict() {
	records := s.seedRecordsIn(serverNamespace, setName, restoreRecords)
	backupID, backup := s.backUp(s.backupRequest(infomodels.BackupPolicyStrict))

	s.putRecord(setName, restoreRecords, as.BinMap{binID: int64(restoreRecords)})

	status, seen := s.restore(s.restoreRequest(infomodels.RestorePolicyStrict, backupID))

	s.assertNamespaceHolds(setName, records)

	s.True(sawClearRequired(seen), "the job never reported Clear required")
	s.Equal(infomodels.ClearStateNone, status.Clear)
	s.Positive(status.ClearZeroedBytes)

	s.Equal(infomodels.RestoreKindCold, status.Kind)
	s.Equal(infomodels.ConsistencyStrict, status.SourceConsistency)
	s.Equal(backup.RecsBackedUp, status.Total)
	s.EqualValues(restoreRecords, status.Applied)
	s.Equal(backup.RecsBackedUp-restoreRecords, status.Filtered)
	s.Zero(status.FilteredNotOurs)
	s.Zero(status.Deletes)
	s.Zero(status.Failed)
}

// sawClearRequired reports whether a status in seen asked for the storage to be
// cleared.
func sawClearRequired(seen []*infomodels.ResponseRestoreState) bool {
	for _, status := range seen {
		if status.Clear == infomodels.ClearStateRequired {
			return true
		}
	}

	return false
}

// TestRestoreStrictChain is SB-15: a strict restore of a full backup and an incremental
// one taken after some records were durably deleted and others updated applies the
// deletes of the second backup: the namespace holds the records as they were at the
// second backup, and Deletes counts the deletes.
//
// SB-32: a fuzzy restore of the same chain into the emptied namespace applies the
// deletes and updates of the second backup too. ABS restores a full backup and the
// strict backups after it as one job of either policy. Unlike SB-16, where a fuzzy
// restore of one backup applies no deletes, a chain carries the deletes it recorded.
//
// It also reads the two backups through the lister, as ABS builds its chains from
// them: SB-29 checks GetStatistics, and SB-30 the metadata fields of a chain.
func (s *ServerBackupSuite) TestRestoreStrictChain() {
	const changed = 10

	records := s.seedRecordsIn(serverNamespace, setName, restoreRecords)
	fullID, full := s.backUp(s.backupRequest(infomodels.BackupPolicyStrict))

	// The changes land in a later second than the full backup started in.
	time.Sleep(windowGap)

	durable := as.NewWritePolicy(0, 0)
	durable.DurableDelete = true

	for _, r := range records[:changed] {
		existed, err := s.client.Delete(durable, r.key)
		s.Require().NoError(err)
		s.Require().True(existed)
	}

	want := s.updateRecords(records[changed:], changed)

	request := s.backupRequest(infomodels.BackupPolicyStrict)
	request.ModifiedAfter = strconv.FormatInt(full.StartTime.Unix()+1, 10)
	incrID, incr := s.backUp(request)

	status, _ := s.restore(s.restoreRequest(infomodels.RestorePolicyStrict, fullID, incrID))

	s.assertNamespaceHolds(setName, want)

	s.EqualValues(2, status.BackupEntries)
	s.Equal(full.RecsBackedUp+incr.RecsBackedUp, status.Total)
	s.EqualValues(changed, status.Deletes)
	s.EqualValues(restoreRecords, status.Applied, "the live records and the deletes")
	s.Zero(status.Failed)

	s.Run("SB-32 fuzzy restore of the chain", func() {
		s.emptyNamespace(serverNamespace)

		fuzzy, _ := s.restore(s.restoreRequest(infomodels.RestorePolicyFuzzy, fullID, incrID))

		s.assertNamespaceHolds(setName, want)
		s.Equal(infomodels.RestoreKindFuzzy, fuzzy.Kind)
		s.EqualValues(2, fuzzy.BackupEntries)
		// The incremental backup holds each tombstone once per round that read it, and a
		// fuzzy restore applies every copy.
		s.GreaterOrEqual(fuzzy.Deletes, uint64(changed))
		s.LessOrEqual(fuzzy.Deletes, uint64(2*changed))
		s.Zero(fuzzy.Failed)
	})

	s.Run("SB-29 statistics", func() {
		fullStats := s.assertStrictStatistics(fullID, full)
		s.EqualValues(restoreRecords, fullStats.RecordCount, "the records seeded")
		s.assertStrictStatistics(incrID, incr)
	})

	s.Run("SB-30 chain metadata", func() {
		fullMeta := s.assertStrictMetadata(fullID, full, listermodels.BackupTypeFull)
		s.Zero(fullMeta.ModifiedAfterUnixS)

		incrMeta := s.assertStrictMetadata(incrID, incr, listermodels.BackupTypeIncremental)
		s.Equal(full.StartTime.Unix()+1, incrMeta.ModifiedAfterUnixS)
		s.Greater(incrMeta.CheckpointMs, fullMeta.CheckpointMs)
	})
}

// TestRestoreFuzzyIntoLive is SB-16: a fuzzy restore into a live namespace writes back
// the records that are gone and leaves alone the ones whose live generation is not
// lower than the backup's: the ones updated since and the ones untouched. It applies
// no deletes, so a record written after the backup stays. The counters are exact:
// GenerationSkipped counts the records left alone, Filtered is GenerationSkipped, and
// Applied counts the records written back.
func (s *ServerBackupSuite) TestRestoreFuzzyIntoLive() {
	const updated, untouched = 10, 10

	records := s.seedRecordsIn(serverNamespace, setName, restoreRecords)
	backupID, _ := s.backUp(s.backupRequest(infomodels.BackupPolicyFuzzy))

	want := s.updateRecords(records, updated)

	for _, r := range records[updated+untouched:] {
		existed, err := s.client.Delete(nil, r.key)
		s.Require().NoError(err)
		s.Require().True(existed)
	}

	newer := s.seedRecordsIn(serverNamespace, otherSetName, 5)

	status, _ := s.restore(s.restoreRequest(infomodels.RestorePolicyFuzzy, backupID))

	s.assertNamespaceHolds(setName, want)
	s.assertNamespaceHolds(otherSetName, newer)

	s.Equal(infomodels.RestoreKindFuzzy, status.Kind)
	s.EqualValues(restoreRecords, status.Total)
	s.EqualValues(updated+untouched, status.GenerationSkipped)
	s.Equal(status.GenerationSkipped, status.Filtered)
	s.EqualValues(restoreRecords-updated-untouched, status.Applied)
	s.Zero(status.Deletes)
	s.Zero(status.Failed)
}

// TestRestoreSettingsEcho is SB-17: every non-zero restore setting the status reports
// is echoed in it, the fuzzy-only ones included.
func (s *ServerBackupSuite) TestRestoreSettingsEcho() {
	s.seedRecordsIn(serverNamespace, setName, 10)
	backupID, _ := s.backUp(s.backupRequest(infomodels.BackupPolicyFuzzy))

	request := s.restoreRequest(infomodels.RestorePolicyFuzzy, backupID)
	request.RestoreWorkerThreads = 3
	request.RestoreDownloadThreads = 5
	request.RestoreRPS = 2000
	request.ExtraTTL = 60
	request.MaxInflight = 64
	request.IgnoreRecordError = new(true)

	status, _ := s.restore(request)

	s.EqualValues(request.RestoreWorkerThreads, status.RestoreWorkerThreads)
	s.EqualValues(request.RestoreDownloadThreads, status.RestoreDownloadThreads)
	s.EqualValues(request.RestoreRPS, status.RestoreRPS)
	s.EqualValues(request.ExtraTTL, status.ExtraTTL)
	s.EqualValues(request.MaxInflight, status.MaxInflight)
	s.True(status.IgnoreRecordError)
}

// recordTTL and extraTTL are the expiry of the records TestRestoreExtraTTL seeds, and
// the time it adds on restore. ttlSlack covers the seconds the test takes.
const (
	recordTTL = 3600
	extraTTL  = 1800
	ttlSlack  = 120
)

// TestRestoreExtraTTL is SB-18: ExtraTTL extends the expiry of every restored record
// that expires, and leaves records that never expire alone. TTLExtended counts the
// records it extended.
func (s *ServerBackupSuite) TestRestoreExtraTTL() {
	const expiring, lasting = 10, 10

	expires := as.NewWritePolicy(0, recordTTL)
	lasts := as.NewWritePolicy(0, as.TTLDontExpire)

	for i := range expiring + lasting {
		policy := expires
		if i >= expiring {
			policy = lasts
		}

		key, err := as.NewKey(serverNamespace, setName, i)
		s.Require().NoError(err)
		s.Require().NoError(s.client.Put(policy, key, as.BinMap{binID: int64(i)}))
	}

	backupID, _ := s.backUp(s.backupRequest(infomodels.BackupPolicyFuzzy))
	s.emptyNamespace(serverNamespace)

	request := s.restoreRequest(infomodels.RestorePolicyFuzzy, backupID)
	request.ExtraTTL = extraTTL
	status, _ := s.restore(request)

	s.EqualValues(expiring, status.TTLExtended)
	s.Zero(status.TTLClamped)

	for i := range expiring + lasting {
		record := s.recordGet(setName, i)
		s.Require().NotNil(record, "record %d", i)

		if i >= expiring {
			s.Equal(uint32(math.MaxUint32), record.Expiration, "record %d never expires", i)

			continue
		}

		s.LessOrEqual(record.Expiration, uint32(recordTTL+extraTTL), "record %d", i)
		s.Greater(record.Expiration, uint32(recordTTL+extraTTL-ttlSlack), "record %d", i)
	}
}

// TestRestoreSetList is SB-19: SetList on a restore restores only the listed sets of a
// backup that holds more.
func (s *ServerBackupSuite) TestRestoreSetList() {
	records := s.seedRecordsIn(serverNamespace, setName, 20)
	s.seedRecordsIn(serverNamespace, otherSetName, 15)

	backupID, _ := s.backUp(s.backupRequest(infomodels.BackupPolicyFuzzy))
	s.emptyNamespace(serverNamespace)

	request := s.restoreRequest(infomodels.RestorePolicyFuzzy, backupID)
	request.SetList = setName
	s.restore(request)

	s.assertNamespaceHolds(setName, records)
	s.assertNamespaceHolds(otherSetName, nil)
}

// slowRestoreRPS makes a strict restore of progressRecords run for over a minute, long
// enough to abort it while it runs.
const slowRestoreRPS = 50

// TestAbortRestoreThenOpen is SB-20: AbortRestore on a running strict restore ends it as
// ABORTED with AbortOrigin operator, and leaves the namespace gated: a write is refused.
// OpenRestore right after the abort opens it, and it then takes writes. Its subtest is
// SB-31: a cold restore of corrupt segments ends ABORTED by the server, keeps the
// namespace gated, and OpenRestore opens it. That subtest also runs SB-33 for a
// restore: the node reports FAILED first, with no finish time, and the job goes on to
// ABORTED.
func (s *ServerBackupSuite) TestAbortRestoreThenOpen() {
	s.seedRecordsIn(serverNamespace, setName, progressRecords)
	backupID, _ := s.backUp(s.backupRequest(infomodels.BackupPolicyStrict))

	ctx := s.T().Context()
	info := s.serverInfo()

	request := s.restoreRequest(infomodels.RestorePolicyStrict, backupID)
	request.RestoreRPS = slowRestoreRPS

	jobID, err := info.StartRestore(ctx, request)
	s.Require().NoError(err)

	running := s.pollRestore(serverNamespace, jobID, func(status *infomodels.ResponseRestoreState) bool {
		if status.Clear == infomodels.ClearStateRequired {
			s.Require().NoError(info.ClearRestoreStorage(ctx, serverNamespace, jobID))

			return false
		}

		return status.NsState == infomodels.NamespaceStateRestoring || status.State != infomodels.RestoreStateActive
	})
	s.Require().Equal(infomodels.RestoreStateActive, running.State, "the restore ended before the abort")

	s.Require().NoError(info.AbortRestore(ctx, serverNamespace, jobID))

	aborted := s.pollRestore(serverNamespace, jobID, func(status *infomodels.ResponseRestoreState) bool {
		return restoreEnded(status.State)
	})
	s.Require().Equal(infomodels.RestoreStateAborted, aborted.State)
	s.Equal(infomodels.AbortOriginOperator, aborted.AbortOrigin)
	s.NotEqual(infomodels.NamespaceStateNone, aborted.NsState, "an aborted cold restore keeps the namespace gated")

	key, err := as.NewKey(serverNamespace, setName, progressRecords)
	s.Require().NoError(err)

	s.assertWriteRefused(key)

	s.Require().NoError(info.OpenRestore(ctx, serverNamespace))

	writable := s.eventually(serverJobTimeout, pollInterval, func() bool {
		return s.client.Put(nil, key, as.BinMap{binID: int64(progressRecords)}) == nil
	})
	s.True(writable, "the namespace takes no writes after OpenRestore")

	s.Run("SB-31 open after a failed restore", func() {
		s.corruptSegments(backupID)

		failedID, err := info.StartRestore(ctx, s.restoreRequest(infomodels.RestorePolicyStrict, backupID))
		s.Require().NoError(err)

		var states []infomodels.RestoreState

		ended := s.pollRestoreEvery(serverNamespace, failedID, failedPollInterval,
			func(status *infomodels.ResponseRestoreState) bool {
				if len(states) == 0 || states[len(states)-1] != status.State {
					states = append(states, status.State)
				}

				if status.State == infomodels.RestoreStateFailed {
					s.Zero(status.FinishTime, "SB-33: a FAILED restore has a finish time")
				}

				if status.Clear == infomodels.ClearStateRequired {
					s.Require().NoError(info.ClearRestoreStorage(ctx, serverNamespace, failedID))

					return false
				}

				return restoreEnded(status.State)
			})
		s.T().Logf("states: %v", states)

		s.Contains(states, infomodels.RestoreStateFailed, "SB-33: the node never reported FAILED")
		s.Require().Equal(infomodels.RestoreStateAborted, ended.State, "the restore of a corrupt backup")
		s.Equal(infomodels.AbortOriginServer, ended.AbortOrigin)
		s.NotEmpty(ended.ErrorReason)
		s.NotEqual(infomodels.NamespaceStateNone, ended.NsState, "a failed cold restore keeps the namespace gated")
		s.assertWriteRefused(key)

		s.Require().NoError(info.OpenRestore(ctx, serverNamespace))

		opened := s.eventually(serverJobTimeout, pollInterval, func() bool {
			return s.client.Put(nil, key, as.BinMap{binID: int64(progressRecords)}) == nil
		})
		s.True(opened, "the namespace takes no writes after OpenRestore")
	})
}

// assertWriteRefused requires a write of key to fail: its namespace is gated by a
// restore. The write is tried once.
func (s *ServerBackupSuite) assertWriteRefused(key *as.Key) {
	s.T().Helper()

	policy := as.NewWritePolicy(0, 0)
	policy.MaxRetries = 0

	err := s.client.Put(policy, key, as.BinMap{binID: int64(progressRecords)})
	s.Require().Error(err, "the gated namespace took a write")
	s.T().Logf("write to the gated namespace: %v", err)
}

// corruptSegments overwrites every data segment of the backup jobID with bytes that
// are not a segment.
func (s *ServerClusterSuite) corruptSegments(jobID string) {
	s.T().Helper()

	corrupted := 0

	for _, key := range s.objectKeys(path.Join(s.storagePath(), jobID) + "/") {
		if strings.HasSuffix(key, ".seg") {
			s.putObject(key, []byte("not a segment"))
			corrupted++
		}
	}

	s.Require().Positive(corrupted, "the backup %s has no segment", jobID)
}

// assertStrictStatistics is SB-29: GetStatistics of the strict backup jobID counts what
// the job's final status reports. ABS shows these counts for every backup. It returns
// the statistics, for the caller to anchor the counts.
func (s *ServerClusterSuite) assertStrictStatistics(jobID string, status *infomodels.ResponseBackupState,
) listermodels.Statistics {
	s.T().Helper()

	stats, err := s.lister().GetStatistics(s.T().Context(), jobID)
	s.Require().NoError(err)

	s.Equal(status.RecsBase, stats.RecordCount, jobID)
	s.Equal(status.RecsQueryIncr, stats.IncrRecordCount, jobID)
	s.Equal(status.RecsChangeIncr, stats.ChangeRecordCount, jobID)
	s.Positive(stats.IncrRecordCount, "%s: a strict backup's incremental round", jobID)
	s.Positive(stats.ByteCount, jobID)
	s.Positive(stats.FileCount, jobID)

	return stats
}

// assertStrictMetadata is SB-30: the metadata of the complete strict backup jobID says
// its type, the consistency it achieved, and a checkpoint, in Citrusleaf epoch
// milliseconds, within the job's run: from its start to its finish time. ABS takes the checkpoint as the time the backup
// is consistent to. It returns the metadata.
func (s *ServerBackupSuite) assertStrictMetadata(jobID string, status *infomodels.ResponseBackupState,
	backupType listermodels.BackupType,
) listermodels.Metadata {
	s.T().Helper()

	meta, err := s.lister().GetMetadata(s.T().Context(), jobID)
	s.Require().NoError(err)

	s.Equal(backupType, meta.BackupType, jobID)
	s.Equal(listermodels.BackupStatusComplete, meta.Status, jobID)
	s.Equal(listermodels.AchievedConsistencyStrict, meta.AchievedConsistency, jobID)
	s.Zero(meta.BaseScanEndMs, "%s: a strict backup has no base scan end", jobID)

	finished := s.waitBackupFinishTime(jobID).FinishTime
	checkpoint := citrusleafTime(meta.CheckpointMs)
	s.False(checkpoint.Before(status.StartTime), "%s: checkpoint %s before the start %s",
		jobID, checkpoint, status.StartTime)
	s.False(checkpoint.After(finished), "%s: checkpoint %s after the finish %s", jobID, checkpoint, finished)

	return meta
}

// citrusleafTime converts ms, in milliseconds since the Citrusleaf epoch, to a time.
func citrusleafTime(ms int64) time.Time {
	return time.UnixMilli(ms + types.CITRUSLEAF_EPOCH*1000).UTC()
}

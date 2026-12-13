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

package models

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	testJobID     = "260922T103653-5xsr"
	testNamespace = "source-ns1"

	testStartTimeStr  = "2026-09-22 10.36.53.415 UTC"
	testFinishTimeStr = "2026-09-22 10.41.20.077 UTC"

	testErrorReason    = "storage unreachable"
	testFallbackReason = "node BB9020011AC4202 failed after the base scan"
	testAbortReason    = "aborted by operator"
)

var (
	testStartTime  = time.Date(2026, 9, 22, 10, 36, 53, 415000000, time.UTC)
	testFinishTime = time.Date(2026, 9, 22, 10, 41, 20, 77000000, time.UTC)
)

func TestNewResponseBackupState(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		input []InfoMap
		want  *ResponseBackupState
	}{
		{
			name: "running job, optional fields absent",
			input: []InfoMap{
				{
					"job-id":                   testJobID,
					"ns":                       testNamespace,
					"state":                    "INCR_SCAN_ACTIVE",
					"recs_base":                "515423",
					"recs_query_incr":          "0",
					"recs_change_incr":         "0",
					"recs_filtered":            "0",
					"recs_skipped_xdr_tomb":    "0",
					"recs_read_failed":         "0",
					"partitions_flushed":       "1365",
					"partitions_owned":         "1365",
					"partitions_scanned":       "1365",
					"progress_pct":             "95.00",
					"change_stream_active":     "true",
					"start_time":               testStartTimeStr,
					"finish_time":              "-",
					"partitions_count_pending": "0",
					"count_read_failures":      "0",
					fieldBackupPolicy:          "best-effort",
					fieldAchievedConsistency:   "-",
					"fallback_reason":          testFallbackReason,
					"recs_per_sec":             "1200",
					"buffers_scan_cap":         "48",
					fieldLastLapMs:             "250",
				},
			},
			want: &ResponseBackupState{
				JobID:              testJobID,
				Namespace:          testNamespace,
				State:              BackupStateIncrScanActive,
				Policy:             BackupPolicyBestEffort,
				FallbackReason:     testFallbackReason,
				RecsPerSec:         1200,
				BuffersScanCap:     48,
				LastLapMs:          new(uint64(250)),
				RecsBase:           515423,
				PartitionsFlushed:  1365,
				PartitionsOwned:    1365,
				PartitionsScanned:  1365,
				ProgressPct:        95.00,
				ChangeStreamActive: true,
				StartTime:          testStartTime,
			},
		},
		{
			name: "completed job with every field reported",
			input: []InfoMap{
				{
					"job-id":                           testJobID,
					"ns":                               testNamespace,
					"state":                            "COMPLETE",
					"backup-rps":                       "500",
					"backup-worker-threads":            "8",
					"backup-upload-threads":            "16",
					"backup-s3-throughput-target-gbps": "25",
					"bytes_backed_up":                  "12000",
					"bytes_base":                       "10000",
					"bytes_query_incr":                 "1500",
					"bytes_change_incr":                "500",
					"backpressure_active":              "true",
					"backpressure_activations":         "9",
					"bytes_in_per_sec":                 "2048",
					"bytes_out_per_sec":                "1024",
					"upload_q_depth":                   "4",
					"upload_q_cap":                     "64",
					"buffers_in_use":                   "12",
					"total_buffers_allocated":          "32",
					"recs_backed_up":                   "1200",
					"recs_base":                        "1000",
					"recs_query_incr":                  "150",
					"recs_change_incr":                 "50",
					"recs_filtered":                    "7",
					"recs_filter_exits":                "4",
					"upload_permanent_failures":        "6",
					"recs_degenerate":                  "3",
					"recs_skipped_xdr_tomb":            "2",
					"recs_read_failed":                 "1",
					"partitions_flushed":               "4096",
					"partitions_owned":                 "4096",
					"partitions_scanned":               "4096",
					"progress_pct":                     "100.00",
					"change_stream_active":             "false",
					"start_time":                       testStartTimeStr,
					"finish_time":                      testFinishTimeStr,
					"partitions_count_pending":         "5",
					"count_read_failures":              "4",
					fieldBackupPolicy:                  "strict",
					fieldAchievedConsistency:           "strict",
					fieldLastLapMs:                     "-",
				},
			},
			want: &ResponseBackupState{
				JobID:                        testJobID,
				Namespace:                    testNamespace,
				State:                        BackupStateComplete,
				Policy:                       BackupPolicyStrict,
				AchievedConsistency:          ConsistencyStrict,
				BackupRPS:                    500,
				BackupWorkerThreads:          8,
				BackupUploadThreads:          16,
				BackupS3ThroughputTargetGbps: 25,
				BytesBackedUp:                12000,
				BytesBase:                    10000,
				BytesQueryIncr:               1500,
				BytesChangeIncr:              500,
				BackpressureActive:           true,
				BackpressureActivations:      9,
				BytesInPerSec:                2048,
				BytesOutPerSec:               1024,
				UploadQDepth:                 4,
				UploadQCap:                   64,
				BuffersInUse:                 12,
				TotalBuffersAllocated:        32,
				RecsBackedUp:                 1200,
				RecsBase:                     1000,
				RecsQueryIncr:                150,
				RecsChangeIncr:               50,
				RecsFiltered:                 7,
				RecsFilterExits:              4,
				UploadPermanentFailures:      6,
				RecsDegenerate:               3,
				RecsSkippedXDRTomb:           2,
				RecsReadFailed:               1,
				PartitionsFlushed:            4096,
				PartitionsOwned:              4096,
				PartitionsScanned:            4096,
				PartitionsCountPending:       5,
				CountReadFailures:            4,
				ProgressPct:                  100.00,
				StartTime:                    testStartTime,
				FinishTime:                   testFinishTime,
			},
		},
		{
			name: "conditional drain_blocked_migrations is read by key",
			input: []InfoMap{
				{
					"job-id":                   testJobID,
					"ns":                       testNamespace,
					"state":                    "FINAL_DRAINING",
					"drain_blocked_migrations": "12",
					"start_time":               testStartTimeStr,
					"finish_time":              "-",
				},
			},
			want: &ResponseBackupState{
				JobID:                  testJobID,
				Namespace:              testNamespace,
				State:                  BackupStateFinalDraining,
				DrainBlockedMigrations: 12,
				StartTime:              testStartTime,
			},
		},
		{
			name: "conditional error_reason is read by key",
			input: []InfoMap{
				{
					"job-id":       testJobID,
					"ns":           testNamespace,
					"state":        "FAILED",
					"error_reason": testErrorReason,
					"start_time":   testStartTimeStr,
					"finish_time":  testFinishTimeStr,
				},
			},
			want: &ResponseBackupState{
				JobID:       testJobID,
				Namespace:   testNamespace,
				State:       BackupStateFailed,
				ErrorReason: testErrorReason,
				StartTime:   testStartTime,
				FinishTime:  testFinishTime,
			},
		},
		{
			name: "conditional abort_origin is read by key",
			input: []InfoMap{
				{
					fieldJobID:       testJobID,
					fieldNamespace:   testNamespace,
					fieldState:       string(BackupStateAborted),
					fieldErrorReason: testAbortReason,
					fieldAbortOrigin: string(AbortOriginOperator),
				},
			},
			want: &ResponseBackupState{
				JobID:       testJobID,
				Namespace:   testNamespace,
				State:       BackupStateAborted,
				ErrorReason: testAbortReason,
				AbortOrigin: AbortOriginOperator,
			},
		},
		{
			name: "timestamp in another layout leaves the time at zero",
			input: []InfoMap{
				{
					fieldJobID:     testJobID,
					fieldState:     string(BackupStateInit),
					fieldStartTime: "20260922T103653.415Z",
				},
			},
			want: &ResponseBackupState{
				JobID: testJobID,
				State: BackupStateInit,
			},
		},
		{
			name: "job that has not started yet",
			input: []InfoMap{
				{
					"job-id":      testJobID,
					"ns":          testNamespace,
					"state":       "INIT",
					"start_time":  "-",
					"finish_time": "-",

					fieldFallbackReason: infoNoValue,
				},
			},
			want: &ResponseBackupState{
				JobID:     testJobID,
				Namespace: testNamespace,
				State:     BackupStateInit,
			},
		},
		{
			name: "unparsable counter leaves the field at zero",
			input: []InfoMap{
				{
					"job-id":             testJobID,
					"state":              "BASE_SCAN_ACTIVE",
					"recs_base":          "not-a-number",
					"partitions_owned":   "also-not-a-number",
					"partitions_flushed": "10",
				},
			},
			want: &ResponseBackupState{
				JobID:             testJobID,
				State:             BackupStateBaseScanActive,
				PartitionsFlushed: 10,
			},
		},
		{
			name: "first entry with a state wins",
			input: []InfoMap{
				{"job-id": testJobID},
				{"job-id": testJobID, "ns": testNamespace, "state": "COMMITTING"},
			},
			want: &ResponseBackupState{
				JobID:     testJobID,
				Namespace: testNamespace,
				State:     BackupStateCommitting,
			},
		},
		{
			name:  "no state at all",
			input: []InfoMap{{"job-id": testJobID}},
			want:  nil,
		},
		{
			name:  "empty response",
			input: nil,
			want:  nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, NewResponseBackupState(tt.input))
		})
	}
}

func TestBackupState_Describe(t *testing.T) {
	t.Parallel()

	tests := []struct {
		state BackupState
		want  string
	}{
		{BackupStateInit, "initializing backup"},
		{BackupStateBaseScanActive, "scanning disk and backing up all records"},
		{BackupStateBaseScanDone, "base scan complete"},
		{
			BackupStateIncrScanActive,
			"capturing live writes and scanning for records updated since base scan",
		},
		{BackupStateStoppingChangeStream, "stopping change stream capture"},
		{BackupStateFinalDraining, "flushing buffered backup segments to object storage"},
		{BackupStateCommitting, "committing backup metadata"},
		{BackupStateComplete, "backup complete"},
		{BackupStateFailed, "backup failed"},
		{BackupStateAborting, "aborting backup"},
		{BackupStateAborted, "backup aborted"},
		{BackupStateUnknown, "unknown backup state"},
		{BackupState("CUSTOM"), "unknown backup state: CUSTOM"},
	}

	for _, tt := range tests {
		t.Run(string(tt.state), func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.state.Describe())
		})
	}
}

func TestResolveBackupState(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		states []BackupState
		want   BackupState
	}{
		{
			name:   "failed once every node is terminal",
			states: []BackupState{BackupStateComplete, BackupStateFailed, BackupStateAborted},
			want:   BackupStateFailed,
		},
		{
			name:   "aborted once every node is terminal",
			states: []BackupState{BackupStateComplete, BackupStateAborted},
			want:   BackupStateAborted,
		},
		{
			name:   "aborting while a node aborts",
			states: []BackupState{BackupStateAborted, BackupStateAborting},
			want:   BackupStateAborting,
		},
		{
			name:   "aborting while a failed job still runs on a node",
			states: []BackupState{BackupStateFailed, BackupStateIncrScanActive},
			want:   BackupStateAborting,
		},
		{
			name:   "aborting while an aborted job still runs on a node",
			states: []BackupState{BackupStateAborted, BackupStateBaseScanActive},
			want:   BackupStateAborting,
		},
		{
			name:   "lowest lifecycle state wins",
			states: []BackupState{BackupStateComplete, BackupStateBaseScanActive, BackupStateIncrScanActive},
			want:   BackupStateBaseScanActive,
		},
		{
			name:   "committing precedes complete",
			states: []BackupState{BackupStateComplete, BackupStateCommitting},
			want:   BackupStateCommitting,
		},
		{
			name:   "all complete",
			states: []BackupState{BackupStateComplete, BackupStateComplete},
			want:   BackupStateComplete,
		},
		{
			name:   "complete mixed with unknown",
			states: []BackupState{BackupStateComplete, BackupStateUnknown},
			want:   BackupStateUnknown,
		},
		{
			name:   "complete mixed with a state this package does not know",
			states: []BackupState{BackupStateComplete, "SOMETHING_NEW"},
			want:   BackupStateUnknown,
		},
		{
			name:   "failed mixed with unknown is not hidden",
			states: []BackupState{BackupStateFailed, BackupStateUnknown},
			want:   BackupStateAborting,
		},
		{
			name:   "aborted mixed with a state this package does not know is not hidden",
			states: []BackupState{BackupStateAborted, "SOMETHING_NEW"},
			want:   BackupStateAborting,
		},
		{
			name:   "unknown when no known states",
			states: []BackupState{BackupStateUnknown},
			want:   BackupStateUnknown,
		},
		{
			name:   "unknown when no states at all",
			states: nil,
			want:   BackupStateUnknown,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, ResolveBackupState(tt.states))
		})
	}
}

func TestMergeResponseBackupStates(t *testing.T) {
	t.Parallel()

	startEarly := testStartTime
	startLate := testStartTime.Add(time.Second)
	finishEarly := testFinishTime.Add(-time.Second)
	finishLate := testFinishTime

	tests := []struct {
		name     string
		statuses []*ResponseBackupState
		want     *ResponseBackupState
	}{
		{
			name: "counters summed, earliest start and latest finish kept",
			statuses: []*ResponseBackupState{
				{
					JobID:                   testJobID,
					Namespace:               testNamespace,
					State:                   BackupStateComplete,
					BackupWorkerThreads:     8,
					BytesBackedUp:           5000,
					BackpressureActivations: 2,
					UploadQDepth:            3,
					RecsBackedUp:            500,
					RecsBase:                400,
					RecsQueryIncr:           60,
					RecsChangeIncr:          40,
					RecsFiltered:            5,
					RecsFilterExits:         2,
					UploadPermanentFailures: 1,
					RecsDegenerate:          2,
					RecsSkippedXDRTomb:      1,
					RecsReadFailed:          3,
					DrainBlockedMigrations:  4,
					CountReadFailures:       6,
					PartitionsFlushed:       2048,
					PartitionsOwned:         2048,
					PartitionsScanned:       2048,
					PartitionsCountPending:  7,
					ProgressPct:             100,
					StartTime:               startLate,
					FinishTime:              finishLate,
					Policy:                  BackupPolicyBestEffort,
					AchievedConsistency:     ConsistencyStrict,
					RecsPerSec:              100,
					BuffersScanCap:          48,
					LastLapMs:               new(uint64(250)),
				},
				{
					JobID:                   testJobID,
					Namespace:               testNamespace,
					State:                   BackupStateBaseScanActive,
					BackupWorkerThreads:     8,
					BytesBackedUp:           4000,
					BackpressureActive:      true,
					BackpressureActivations: 1,
					UploadQDepth:            1,
					RecsBackedUp:            485,
					RecsBase:                400,
					RecsQueryIncr:           45,
					RecsChangeIncr:          40,
					RecsFiltered:            5,
					RecsFilterExits:         1,
					UploadPermanentFailures: 2,
					RecsDegenerate:          2,
					RecsSkippedXDRTomb:      1,
					RecsReadFailed:          3,
					DrainBlockedMigrations:  4,
					CountReadFailures:       6,
					PartitionsFlushed:       1024,
					PartitionsOwned:         2048,
					PartitionsScanned:       1024,
					PartitionsCountPending:  7,
					ProgressPct:             50,
					ChangeStreamActive:      true,
					StartTime:               startEarly,
					FinishTime:              finishEarly,
					Policy:                  BackupPolicyBestEffort,
					AchievedConsistency:     ConsistencyFuzzy,
					FallbackReason:          testFallbackReason,
					RecsPerSec:              50,
					BuffersScanCap:          48,
					LastLapMs:               new(uint64(1200)),
				},
			},
			want: &ResponseBackupState{
				JobID:                   testJobID,
				Namespace:               testNamespace,
				State:                   BackupStateBaseScanActive,
				BackupWorkerThreads:     8,
				BytesBackedUp:           9000,
				BackpressureActive:      true,
				BackpressureActivations: 3,
				UploadQDepth:            4,
				RecsBackedUp:            985,
				RecsBase:                800,
				RecsQueryIncr:           105,
				RecsChangeIncr:          80,
				RecsFiltered:            10,
				RecsFilterExits:         3,
				UploadPermanentFailures: 3,
				RecsDegenerate:          4,
				RecsSkippedXDRTomb:      2,
				RecsReadFailed:          6,
				DrainBlockedMigrations:  8,
				CountReadFailures:       12,
				PartitionsFlushed:       3072,
				PartitionsOwned:         4096,
				PartitionsScanned:       3072,
				PartitionsCountPending:  14,
				ProgressPct:             75,
				ChangeStreamActive:      true,
				StartTime:               startEarly,
				FinishTime:              finishLate,
				Policy:                  BackupPolicyBestEffort,
				AchievedConsistency:     ConsistencyFuzzy,
				FallbackReason:          testFallbackReason,
				RecsPerSec:              150,
				BuffersScanCap:          96,
				LastLapMs:               new(uint64(1200)),
			},
		},
		{
			name: "finish time is the latest once every node finished",
			statuses: []*ResponseBackupState{
				{JobID: testJobID, Namespace: testNamespace, State: BackupStateComplete, FinishTime: testStartTime},
				{JobID: testJobID, Namespace: testNamespace, State: BackupStateComplete, FinishTime: testFinishTime},
			},
			want: &ResponseBackupState{
				JobID:      testJobID,
				Namespace:  testNamespace,
				State:      BackupStateComplete,
				FinishTime: testFinishTime,
			},
		},
		{
			name: "finish time is zero while a node has not finished",
			statuses: []*ResponseBackupState{
				{JobID: testJobID, Namespace: testNamespace, State: BackupStateFailed, FinishTime: testFinishTime},
				{JobID: testJobID, Namespace: testNamespace, State: BackupStateBaseScanActive},
			},
			want: &ResponseBackupState{
				JobID:     testJobID,
				Namespace: testNamespace,
				State:     BackupStateAborting,
			},
		},
		{
			name: "job id and namespace are taken from the first row that is not a stub",
			statuses: []*ResponseBackupState{
				{JobID: testJobID, Namespace: infoNoName, State: BackupStateFailed},
				{JobID: testJobID, Namespace: testNamespace, State: BackupStateAborted},
			},
			want: &ResponseBackupState{
				JobID:     testJobID,
				Namespace: testNamespace,
				State:     BackupStateFailed,
			},
		},
		{
			name: "first reported error reason and abort origin are kept",
			statuses: []*ResponseBackupState{
				{JobID: testJobID, Namespace: testNamespace, State: BackupStateAborted},
				{
					JobID: testJobID, Namespace: testNamespace, State: BackupStateAborted,
					ErrorReason: testErrorReason, AbortOrigin: AbortOriginServer,
				},
				{
					JobID: testJobID, Namespace: testNamespace, State: BackupStateAborted,
					ErrorReason: testAbortReason, AbortOrigin: AbortOriginCluster,
				},
			},
			want: &ResponseBackupState{
				JobID:       testJobID,
				Namespace:   testNamespace,
				State:       BackupStateAborted,
				ErrorReason: testErrorReason,
				AbortOrigin: AbortOriginServer,
			},
		},
		{
			name: "nil entries are skipped",
			statuses: []*ResponseBackupState{
				nil,
				{JobID: testJobID, Namespace: testNamespace, State: BackupStateInit},
			},
			want: &ResponseBackupState{
				JobID:     testJobID,
				Namespace: testNamespace,
				State:     BackupStateInit,
			},
		},
		{
			name:     "no statuses",
			statuses: nil,
			want:     nil,
		},
		{
			name:     "only nil statuses",
			statuses: []*ResponseBackupState{nil, nil},
			want:     nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := MergeResponseBackupStates(tt.statuses)
			if tt.want == nil {
				require.Nil(t, got)
				return
			}

			require.NotNil(t, got)
			assert.Equal(t, tt.want, got)
		})
	}
}

// TestResponseBackupState_IsFinishedCommitted drives the merged status of a job
// through the node rows the server reports as the job ends.
func TestResponseBackupState_IsFinishedCommitted(t *testing.T) {
	t.Parallel()

	complete := &ResponseBackupState{
		JobID: testJobID, Namespace: testNamespace, State: BackupStateComplete,
		FinishTime: testFinishTime, AchievedConsistency: ConsistencyStrict,
	}

	tests := []struct {
		name          string
		statuses      []*ResponseBackupState
		wantFinished  bool
		wantCommitted bool
		wantState     BackupState
	}{
		{
			name:          "complete on every node",
			statuses:      []*ResponseBackupState{complete, complete},
			wantFinished:  true,
			wantCommitted: true,
			wantState:     BackupStateComplete,
		},
		{
			name: "committed around a node that stays failed",
			statuses: []*ResponseBackupState{complete, {
				JobID: testJobID, Namespace: testNamespace, State: BackupStateFailed,
				FinishTime: testFinishTime, AchievedConsistency: ConsistencyStrict, ErrorReason: testErrorReason,
			}},
			wantFinished:  true,
			wantCommitted: true,
			wantState:     BackupStateFailed,
		},
		{
			name: "failed node not torn down yet",
			statuses: []*ResponseBackupState{complete, {
				JobID: testJobID, Namespace: testNamespace, State: BackupStateFailed, ErrorReason: testErrorReason,
			}},
			wantCommitted: true,
			wantState:     BackupStateFailed,
		},
		{
			name: "stub not retired yet",
			statuses: []*ResponseBackupState{complete, {
				JobID: testJobID, Namespace: infoNoName, State: BackupStateFailed, ErrorReason: testErrorReason,
			}},
			wantCommitted: true,
			wantState:     BackupStateFailed,
		},
		{
			name: "aborted on every node",
			statuses: []*ResponseBackupState{
				{
					JobID: testJobID, Namespace: testNamespace, State: BackupStateAborted,
					FinishTime: testFinishTime, AbortOrigin: AbortOriginServer, ErrorReason: testErrorReason,
				},
				{
					JobID: testJobID, Namespace: testNamespace, State: BackupStateAborted,
					FinishTime: testFinishTime, AbortOrigin: AbortOriginServer,
				},
			},
			wantFinished: true,
			wantState:    BackupStateAborted,
		},
		{
			name: "running",
			statuses: []*ResponseBackupState{
				{JobID: testJobID, Namespace: testNamespace, State: BackupStateBaseScanActive},
				{JobID: testJobID, Namespace: testNamespace, State: BackupStateBaseScanDone},
			},
			wantState: BackupStateBaseScanActive,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := MergeResponseBackupStates(tt.statuses)

			require.NotNil(t, got)
			assert.Equal(t, tt.wantFinished, got.IsFinished(), "finished")
			assert.Equal(t, tt.wantCommitted, got.Committed(), "committed")
			assert.Equal(t, tt.wantState, got.State)
		})
	}
}

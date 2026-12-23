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

package asinfo

import (
	"reflect"
	"slices"
	"strings"
	"testing"

	infomodels "github.com/aerospike/backup-go/pkg/asinfo/models"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// requestFieldRow is one optional field of a request: how to set it, and the one
// parameter the command gains for it.
type requestFieldRow[R any] struct {
	// field is the name of the request field, as reflect reports it.
	field string
	// base, if set, prepares the minimal request the field needs, such as the
	// policy a policy-only field requires. The field's parameter is the only one
	// the command gains over the command of that prepared request.
	base func(*R)
	set  func(*R)
	// param is the key=value the command gains.
	param string
}

// TestInfoCommands_UnsetFieldsOmitted is SB-4 (tests/e2e/README.md): a request field
// that is unset (a zero number, an empty string, a nil pointer) is left out of the
// command, so the server applies its own default. A field that is set adds exactly
// its one parameter, and a pointer set to a zero value is sent. Every optional field
// of RequestBackup and RequestRestore is listed below, and the test fails when a new
// field is added without a row here.
//
// aerospike-backup-service sends zero for every limit the user left unset and relies
// on this.
func TestInfoCommands_UnsetFieldsOmitted(t *testing.T) {
	t.Parallel()

	cmds := newInfoCommands(infomodels.AerospikeVersionSupportsIntegratedBackup)

	t.Run("backup", func(t *testing.T) {
		t.Parallel()

		rows := append(commonFields(func(r *infomodels.RequestBackup) *infomodels.RequestCommon {
			return &r.RequestCommon
		}), []requestFieldRow[infomodels.RequestBackup]{
			{field: "BinList", set: func(r *infomodels.RequestBackup) { r.BinList = "b1,b2" }, param: "bin-list=b1,b2"},
			{
				field: "ModifiedBefore", set: func(r *infomodels.RequestBackup) { r.ModifiedBefore = "1700000100" },
				param: "modified-before=1700000100",
			},
			{
				field: "ModifiedAfter", set: func(r *infomodels.RequestBackup) { r.ModifiedAfter = "1700000000" },
				param: "modified-after=1700000000",
			},
			{field: "BackupRPS", set: func(r *infomodels.RequestBackup) { r.BackupRPS = 1000 }, param: "backup-rps=1000"},
			{
				field: "BackupWorkerThreads", set: func(r *infomodels.RequestBackup) { r.BackupWorkerThreads = 4 },
				param: "backup-worker-threads=4",
			},
			{
				field: "BackupUploadThreads", set: func(r *infomodels.RequestBackup) { r.BackupUploadThreads = 2 },
				param: "backup-upload-threads=2",
			},
			{
				field: "BackupS3ThroughputTargetGbps",
				set:   func(r *infomodels.RequestBackup) { r.BackupS3ThroughputTargetGbps = 5 },
				param: "backup-s3-throughput-target-gbps=5",
			},
			{
				field: "Policy", set: func(r *infomodels.RequestBackup) { r.Policy = infomodels.BackupPolicyFuzzy },
				param: "backup-policy=fuzzy",
			},
			{field: "NoConfig", set: func(r *infomodels.RequestBackup) { r.NoConfig = new(false) }, param: "no-config=false"},
		}...)

		requireEveryOptionalField(t, reflect.TypeFor[infomodels.RequestBackup](), rows, "Namespace", "Storage")

		minimal := func() *infomodels.RequestBackup {
			return &infomodels.RequestBackup{RequestCommon: testCmdMinimalCommon()}
		}
		build := func(r *infomodels.RequestBackup) string {
			cmd, err := cmds.serverBackup(r, testCmdJobID)
			require.NoError(t, err)

			return cmd
		}

		assert.Equal(t, testCmdBackupBase, build(minimal()), "a request with every optional field unset")
		assertOneParamEach(t, rows, minimal, build)
	})

	t.Run("restore", func(t *testing.T) {
		t.Parallel()

		fuzzy := func(r *infomodels.RequestRestore) { r.Policy = infomodels.RestorePolicyFuzzy }

		rows := append(commonFields(func(r *infomodels.RequestRestore) *infomodels.RequestCommon {
			return &r.RequestCommon
		}), []requestFieldRow[infomodels.RequestRestore]{
			{
				field: "IncrementalPath",
				base:  func(r *infomodels.RequestRestore) { r.BackupIDs = testCmdBackupIDsChain },
				set:   func(r *infomodels.RequestRestore) { r.IncrementalPath = "/incr" },
				param: "incremental-path=/incr",
			},
			{
				field: "RestoreWorkerThreads", set: func(r *infomodels.RequestRestore) { r.RestoreWorkerThreads = 4 },
				param: "restore-worker-threads=4",
			},
			{
				field: "RestoreDownloadThreads", set: func(r *infomodels.RequestRestore) { r.RestoreDownloadThreads = 2 },
				param: "restore-download-threads=2",
			},
			{field: "RestoreRPS", set: func(r *infomodels.RequestRestore) { r.RestoreRPS = 500 }, param: "restore-rps=500"},
			{field: "ExtraTTL", set: func(r *infomodels.RequestRestore) { r.ExtraTTL = 60 }, param: "extra-ttl=60"},
			{
				field: "Policy", set: func(r *infomodels.RequestRestore) { r.Policy = infomodels.RestorePolicyStrict },
				param: "restore-policy=strict",
			},
			{field: "MaxInflight", base: fuzzy, set: func(r *infomodels.RequestRestore) { r.MaxInflight = 64 }, param: "max-inflight=64"},
			{
				field: "RetryBaseIntervalMs", base: fuzzy,
				set:   func(r *infomodels.RequestRestore) { r.RetryBaseIntervalMs = new(0) },
				param: "retry-base-interval=0",
			},
			{
				field: "RetryMultiplier", base: fuzzy, set: func(r *infomodels.RequestRestore) { r.RetryMultiplier = 1.5 },
				param: "retry-multiplier=1.5",
			},
			{
				field: "RetryMaxAttempts", base: fuzzy, set: func(r *infomodels.RequestRestore) { r.RetryMaxAttempts = new(0) },
				param: "retry-max-attempts=0",
			},
			{
				field: "IgnoreRecordError", base: fuzzy, set: func(r *infomodels.RequestRestore) { r.IgnoreRecordError = new(false) },
				param: "ignore-record-error=false",
			},
			{
				field: "ApplyMetadataLast", base: fuzzy, set: func(r *infomodels.RequestRestore) { r.ApplyMetadataLast = new(true) },
				param: "apply-metadata-last=true",
			},
			{
				field: "HydrateReplica", set: func(r *infomodels.RequestRestore) { r.HydrateReplica = new(false) },
				param: "hydrate-replica=false",
			},
		}...)

		requireEveryOptionalField(t, reflect.TypeFor[infomodels.RequestRestore](), rows,
			"Namespace", "Storage", "BackupIDs")

		minimal := func() *infomodels.RequestRestore {
			return &infomodels.RequestRestore{RequestCommon: testCmdMinimalCommon(), BackupIDs: testCmdBackupID}
		}
		build := func(r *infomodels.RequestRestore) string {
			cmd, err := cmds.serverRestore(r, testCmdJobID)
			require.NoError(t, err)

			return cmd
		}

		assert.Equal(t, testCmdRestoreBase, build(minimal()), "a request with every optional field unset")
		assertOneParamEach(t, rows, minimal, build)
	})
}

// commonFields returns the rows of the optional RequestCommon fields, for a request
// type R whose RequestCommon common returns.
func commonFields[R any](common func(*R) *infomodels.RequestCommon) []requestFieldRow[R] {
	row := func(field string, set func(*infomodels.RequestCommon), param string) requestFieldRow[R] {
		return requestFieldRow[R]{field: field, set: func(r *R) { set(common(r)) }, param: param}
	}

	return []requestFieldRow[R]{
		row("Path", func(c *infomodels.RequestCommon) { c.Path = testCmdPath }, "path="+testCmdPath),
		row("Bucket", func(c *infomodels.RequestCommon) { c.Bucket = testCmdBucket }, "s3-bucket="+testCmdBucket),
		row("Region", func(c *infomodels.RequestCommon) { c.Region = testCmdRegion }, "s3-region="+testCmdRegion),
		row("Profile", func(c *infomodels.RequestCommon) { c.Profile = testCmdProfile }, "s3-profile="+testCmdProfile),
		row("Endpoint", func(c *infomodels.RequestCommon) { c.Endpoint = testCmdEndpoint }, "s3-endpoint="+testCmdEndpoint),
		row("SetList", func(c *infomodels.RequestCommon) { c.SetList = testCmdSetList }, "set-list="+testCmdSetList),
		row("FilterExp", func(c *infomodels.RequestCommon) { c.FilterExp = testCmdFilterExp }, "filter-exp="+testCmdFilterExp),
		row("NoIndexes", func(c *infomodels.RequestCommon) { c.NoIndexes = new(false) }, "no-indexes=false"),
		row("NoUDFs", func(c *infomodels.RequestCommon) { c.NoUDFs = new(false) }, "no-udfs=false"),
	}
}

// requireEveryOptionalField requires rows to name every exported field of request,
// the fields of embedded structs included, except the required ones.
func requireEveryOptionalField[R any](t *testing.T, request reflect.Type, rows []requestFieldRow[R], required ...string) {
	t.Helper()

	var fields []string

	var walk func(reflect.Type)
	walk = func(typ reflect.Type) {
		for field := range typ.Fields() {
			switch {
			case field.Anonymous:
				walk(field.Type)
			case field.IsExported() && !slices.Contains(required, field.Name):
				fields = append(fields, field.Name)
			}
		}
	}
	walk(request)

	covered := make([]string, 0, len(rows))
	for _, row := range rows {
		covered = append(covered, row.field)
	}

	require.ElementsMatch(t, fields, covered, "every optional field of %s needs a row", request.Name())
}

// assertOneParamEach checks, for each row, that setting the field adds exactly its
// parameter to the command of the minimal request the row starts from.
func assertOneParamEach[R any](t *testing.T, rows []requestFieldRow[R], minimal func() *R, build func(*R) string) {
	t.Helper()

	for _, row := range rows {
		without := minimal()
		if row.base != nil {
			row.base(without)
		}

		with := minimal()
		if row.base != nil {
			row.base(with)
		}

		row.set(with)

		added, removed := diffParams(build(without), build(with))
		assert.Equal(t, []string{row.param}, added, "%s: parameters added", row.field)
		assert.Empty(t, removed, "%s: parameters removed", row.field)
	}
}

// diffParams returns the parameters of the info command got that base lacks, and the
// ones base has that got lacks.
func diffParams(base, got string) (added, removed []string) {
	params := func(cmd string) []string {
		_, list, _ := strings.Cut(cmd, ":")
		return strings.Split(list, ";")
	}

	baseParams, gotParams := params(base), params(got)

	for _, p := range gotParams {
		if !slices.Contains(baseParams, p) {
			added = append(added, p)
		}
	}

	for _, p := range baseParams {
		if !slices.Contains(gotParams, p) {
			removed = append(removed, p)
		}
	}

	return added, removed
}

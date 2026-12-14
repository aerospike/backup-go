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
	"encoding/hex"

	as "github.com/aerospike/aerospike-client-go/v8"
	"github.com/aerospike/backup-go/models"
	"github.com/aerospike/backup-go/tests"
)

// assertBackupHolds checks that contents holds exactly want: every seeded record,
// in its namespace and set, with the bins it was written with, and no other record.
func (s *Suite) assertBackupHolds(contents *backupContents, want []seededRecord) {
	s.T().Helper()

	s.Require().Len(contents.records, len(want), "records in the backup")

	for _, w := range want {
		got, ok := contents.records[hex.EncodeToString(w.key.Digest())]
		s.Require().Truef(ok, "record %v is missing from the backup", w.key)

		s.Equal(w.key.Namespace(), got.Key.Namespace())
		s.Equal(w.key.SetName(), got.Key.SetName())
		s.Equal(w.bins, got.Bins)
	}
}

// assertStatsMatch checks that the job's stats count what is on disk.
func (s *Suite) assertStatsMatch(stats *models.BackupStats, contents *backupContents) {
	s.T().Helper()

	s.Equal(uint64(len(contents.records)), stats.GetReadRecords(), "records read")
	s.Equal(uint64(len(contents.files)), stats.GetFileCount(), "files written")
	s.Equal(uint32(len(contents.sindexes)), stats.GetSIndexes(), "secondary indexes")
	s.Equal(uint32(len(contents.udfs)), stats.GetUDFs(), "UDFs")
}

// assertSeededIndex checks that contents holds exactly the index seedIndex creates.
func (s *Suite) assertSeededIndex(contents *backupContents) {
	s.T().Helper()

	s.Require().Len(contents.sindexes, 1, "secondary indexes in the backup")
	s.Equal(&models.SIndex{
		Namespace: namespace,
		Set:       setName,
		Name:      indexName,
		IndexType: models.BinSIndex,
		Path: models.SIndexPath{
			BinName: binID,
			BinType: models.NumericSIDataType,
		},
	}, contents.sindexes[0])
}

// assertSeededUDF checks that contents holds exactly the UDF seedUDF registers.
func (s *Suite) assertSeededUDF(contents *backupContents) {
	s.T().Helper()

	s.Require().Len(contents.udfs, 1, "UDFs in the backup")
	s.Equal(&models.UDF{
		Name:    udfName,
		Content: []byte(tests.UDF),
		UDFType: models.UDFTypeLUA,
	}, contents.udfs[0])
}

// withOnlyBins returns records with every bin but names removed, as a backup with
// a bin list holds them.
func withOnlyBins(records []seededRecord, names ...string) []seededRecord {
	out := make([]seededRecord, len(records))

	for i, r := range records {
		bins := make(as.BinMap, len(names))
		for _, name := range names {
			bins[name] = r.bins[name]
		}

		out[i] = seededRecord{key: r.key, bins: bins}
	}

	return out
}

// filterRecords returns the records keep accepts, in order.
func filterRecords(records []seededRecord, keep func(seededRecord) bool) []seededRecord {
	var out []seededRecord

	for _, r := range records {
		if keep(r) {
			out = append(out, r)
		}
	}

	return out
}

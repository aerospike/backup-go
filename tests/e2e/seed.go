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
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"slices"

	as "github.com/aerospike/aerospike-client-go/v8"
	"github.com/aerospike/aerospike-client-go/v8/types"
	"github.com/aerospike/backup-go/tests"
)

// partitionCount is the number of partitions in every Aerospike namespace.
const partitionCount = 4096

// seededRecord is a record seedRecords wrote, as a backup must hold it.
type seededRecord struct {
	key  *as.Key
	bins as.BinMap
}

// partitionID is the partition the server stores the record in.
func (r seededRecord) partitionID() int {
	return int(binary.LittleEndian.Uint16(r.key.Digest()[:2]) % partitionCount)
}

// seedRecords writes count records into set, keyed by their position, and returns
// them. Each holds its position in binID, a random number in binValue and a
// string in binName.
//
// The bins are int64 and string because that is how the ASB decoder reads them
// back, so a decoded record compares equal to the seeded one.
func (s *Suite) seedRecords(set string, count int) []seededRecord {
	s.T().Helper()

	return s.seedRecordsIn(namespace, set, count)
}

// seedRecordsIn is seedRecords into namespace ns.
func (s *Suite) seedRecordsIn(ns, set string, count int) []seededRecord {
	s.T().Helper()

	records := make([]seededRecord, count)

	for i := range count {
		key, err := as.NewKey(ns, set, i)
		s.Require().NoError(err)

		bins := as.BinMap{
			binID:    int64(i),
			binValue: rand.Int64(), //nolint:gosec // test data, not security
			binName:  fmt.Sprintf("%s-%d", set, i),
		}

		s.Require().NoError(s.client.Put(nil, key, bins))

		records[i] = seededRecord{key: key, bins: bins}
	}

	return records
}

// seedIndex creates a numeric secondary index on binID in setName and drops it
// when the test ends: truncating the namespace leaves indexes in place.
func (s *Suite) seedIndex() {
	s.T().Helper()

	s.seedIndexIn(namespace)
}

// seedIndexIn is seedIndex in namespace ns.
func (s *Suite) seedIndexIn(ns string) {
	// Captured now: by the time the cleanup runs, testify has moved s.T() on.
	t := s.T()
	t.Helper()

	task, err := s.client.CreateIndex(nil, ns, setName, indexName, binID, as.NUMERIC)
	s.Require().NoError(err)
	s.Require().NoError(<-task.OnComplete())

	// A test may have dropped the index itself: a missing index is not an error.
	t.Cleanup(func() {
		err := s.client.DropIndex(nil, ns, setName, indexName)
		if err != nil && !err.Matches(types.INDEX_NOTFOUND) {
			t.Errorf("drop index %s: %v", indexName, err)
		}
	})
}

// seedUDF registers a Lua UDF and removes it when the test ends: truncating the
// namespace leaves UDFs in place.
func (s *Suite) seedUDF() {
	// Captured now: by the time the cleanup runs, testify has moved s.T() on.
	t := s.T()
	t.Helper()

	task, err := s.client.RegisterUDF(nil, []byte(tests.UDF), udfName, as.LUA)
	s.Require().NoError(err)
	s.Require().NoError(<-task.OnComplete())

	// A test may have removed the UDF itself: then there is nothing to remove.
	t.Cleanup(func() {
		udfs, err := s.client.ListUDF(nil)
		if err != nil {
			t.Errorf("list UDFs: %v", err)
			return
		}

		if !slices.ContainsFunc(udfs, func(udf *as.UDF) bool { return udf.Filename == udfName }) {
			return
		}

		removeTask, err := s.client.RemoveUDF(nil, udfName)
		if err != nil {
			t.Errorf("remove UDF %s: %v", udfName, err)
			return
		}

		// The next test may register the same file: wait until it is gone.
		if err := <-removeTask.OnComplete(); err != nil {
			t.Errorf("remove UDF %s: %v", udfName, err)
		}
	})
}

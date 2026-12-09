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

// Names the tests seed and back up.
const (
	// namespace is the namespace the stock Aerospike image comes with.
	namespace = "test"
	// mappedNamespace is the second namespace of the scan suite's node, which a
	// restore maps namespace to.
	mappedNamespace = "e2eOther"
	// setName is the set most tests seed and back up.
	setName = "e2eSet"
	// otherSetName is a second set, for tests that check what a backup leaves out.
	otherSetName = "e2eOtherSet"

	// binID holds the record's position in the seeded batch: deterministic, so
	// filters can select on it.
	binID = "id"
	// binValue holds a random value: it makes a check specific to this run, so
	// a backup left over from another test cannot pass it.
	binValue = "value"
	// binName holds a string, so records carry more than one bin type.
	binName = "name"

	// indexName is the secondary index seedIndex creates on binID in setName.
	indexName = "e2e_id_idx"
	// udfName is the file name seedUDF registers.
	udfName = "e2e.lua"
)

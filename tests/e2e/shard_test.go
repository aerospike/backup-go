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
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestDealShards checks the deal of the suites' tests over the shards, with no
// container: a test dealt to no shard would pass every run without ever running.
// Every test belongs to exactly one shard for every total from 1 to 16, and every
// entry of slowTests names a test, so a rename fails here rather than going uneven.
func TestDealShards(t *testing.T) {
	names := testNames(suites)
	require.NotEmpty(t, names)

	for _, slow := range slowTests {
		require.Contains(t, names, slow, "slowTests names no test")
	}

	require.Len(t, slowTests, len(slices.Compact(slices.Sorted(slices.Values(slowTests)))),
		"slowTests names a test twice")

	for total := 1; total <= 16; total++ {
		owners := make(map[string]int)

		for _, s := range dealShards(names, total) {
			for test := range s.owns {
				owners[test]++
			}
		}

		for _, test := range names {
			require.Equalf(t, 1, owners[test], "%s: shards owning it, of %d", test, total)
		}

		require.Lenf(t, owners, len(names), "tests dealt over %d shards", total)
	}
}

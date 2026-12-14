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
	"fmt"
	"os"
	"reflect"
	"slices"
	"sort"
	"strings"
)

// envShard splits a run over processes started at the same time: "2/6" makes this
// process the second of six, and it skips the tests of the other shards. Each process
// starts its own containers, so the shards share nothing. It works like ABS's
// ABS_IT_SHARD.
const envShard = "BACKUP_GO_E2E_SHARD"

// slowTests are the tests a run spends most of its time in, longest first, by
// "<runner>/<method>" name: every strict backup, and the suite with several nodes.
// They are dealt apart from the others, so that the longest ones land in different
// shards. A test missing here is dealt with the others: the run is as complete, only
// less even. TestDealShards fails on an entry that names no test.
var slowTests = []string{
	"TestServerBackup/TestRestoreStrictChain",      // two strict backups, ~100 s
	"TestServerBackup/TestAbortRestoreThenOpen",    // strict backup, slowed restore, failed restore, ~78 s
	"TestServerMultiNode/TestMultiNodeStatus",      // two nodes and a strict backup, ~57 s
	"TestServerBackup/TestRestoreStrict",           // strict backup, ~47 s
	"TestServerBackup/TestRequestOmitsUnsetFields", // strict backup and restore (the server default), ~46 s
	"TestServerBackup/TestBackupCompleteStrict",    // strict backup, ~44 s
	"TestServerBackup/TestRunningJobProgress",      // slowed backup and restore, ~25 s
	"TestServerBackup/TestStartRefusals",           // retried refusals, ~22 s
	"TestServerBackup/TestAbortEndedOrUnknownJob",  // retried not-found reads, ~18 s
	"TestServerBackup/TestBackupModifiedWindow",    // three pauses, ~15 s
	"TestScanBackup/TestBandwidth",                 // two throttled jobs, ~7 s
	"TestScanBackup/TestBackupRecordsPerSecond",    // one throttled backup, ~5 s
}

// shard is one of total shares of the tests, and the tests it owns, by
// "<runner>/<method>" name.
type shard struct {
	index, total int
	owns         map[string]bool
}

// ownShard is the share of the tests this process runs: all of them, unless envShard
// is set.
var ownShard *shard

// runners are the runner names of the suites useShardFromEnv dealt.
var runners map[string]bool

// useShardFromEnv deals the test methods of suites, by runner name, over the shards,
// and makes ownShard the one envShard names. A value that names no shard is an error,
// since a process that takes no test would pass.
func useShardFromEnv(suites map[string]any) error {
	index, total := 1, 1

	if value := os.Getenv(envShard); value != "" {
		if _, err := fmt.Sscanf(value, "%d/%d", &index, &total); err != nil || index < 1 || index > total {
			return fmt.Errorf("%s=%q: want index/total, with index from 1 to total", envShard, value)
		}
	}

	ownShard = dealShards(testNames(suites), total)[index-1]

	runners = make(map[string]bool, len(suites))
	for runner := range suites {
		runners[runner] = true
	}

	return nil
}

// testNames returns the "<runner>/<method>" name of every test method of suites, sorted,
// so that every process deals the same list.
func testNames(suites map[string]any) []string {
	var names []string

	for runner, s := range suites {
		for method := range reflect.TypeOf(s).Methods() {
			if strings.HasPrefix(method.Name, "Test") {
				names = append(names, runner+"/"+method.Name)
			}
		}
	}

	sort.Strings(names)

	return names
}

// dealShards deals tests over total shards. The slow ones go over the shards and then
// back, so the shard with the longest test gets the shortest of the next round. The
// others are dealt in turn after them.
func dealShards(tests []string, total int) []*shard {
	shards := make([]*shard, total)
	for i := range shards {
		shards[i] = &shard{index: i + 1, total: total, owns: make(map[string]bool)}
	}

	slow := make([]string, len(slowTests))

	var others []string

	for _, test := range tests {
		if position := slices.Index(slowTests, test); position >= 0 {
			slow[position] = test
		} else {
			others = append(others, test)
		}
	}

	dealt := 0

	for _, test := range slow {
		if test == "" {
			continue
		}

		round, place := dealt/total, dealt%total
		if round%2 == 1 {
			place = total - 1 - place
		}

		shards[place].owns[test] = true
		dealt++
	}

	for _, test := range others {
		shards[dealt%total].owns[test] = true
		dealt++
	}

	return shards
}

// ownsAnyOf reports whether the shard owns a test of runner.
func (s *shard) ownsAnyOf(runner string) bool {
	for test := range s.owns {
		if strings.HasPrefix(test, runner+"/") {
			return true
		}
	}

	return false
}

// skipSuiteOfOtherShards skips the whole suite when this shard owns none of its tests,
// so that it starts no container for it. Every SetupSuite calls it first.
//
// A suite whose runner is not in suites is dealt to no shard, so it would be skipped
// in every process: it fails instead.
func (s *Suite) skipSuiteOfOtherShards() {
	if !runners[s.T().Name()] {
		s.T().Fatalf("runner %s is not in suites (suite_test.go), so no shard would run it", s.T().Name())
	}

	if !ownShard.ownsAnyOf(s.T().Name()) {
		s.T().Skipf("every test runs in another shard: this is %d of %d", ownShard.index, ownShard.total)
	}
}

// skipOtherShards skips a test of another shard. Every SetupTest calls it first, so
// that such a test costs no setup.
func (s *Suite) skipOtherShards() {
	if !ownShard.owns[s.T().Name()] {
		s.T().Skipf("runs in another shard: this is %d of %d", ownShard.index, ownShard.total)
	}
}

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
	"context"
	"fmt"
	"os"
	"testing"

	"github.com/stretchr/testify/suite"
)

// ScanBackupSuite runs scan-based backups (Client.Backup) of one shared Aerospike
// node with security off into local storage, and reads the files back to check
// what they hold.
type ScanBackupSuite struct {
	PlainClusterSuite
}

// ServerBackupSuite runs server-side backup and restore jobs (backup.ServerBackupInfo)
// on a single node of a server build that has them, through a MinIO bucket. It pins
// the guarantees SB-1 to SB-27 that aerospike-backup-service relies on; see README.md.
// It is skipped when no such server build is available.
type ServerBackupSuite struct {
	ServerClusterSuite
}

// MultiNodeServerSuite runs server-side backup and restore jobs on a cluster of
// multiNodeCount nodes of the same server build, for what only shows with more than
// one node: SB-26. It is skipped like ServerBackupSuite.
type MultiNodeServerSuite struct {
	ServerClusterSuite
}

// multiNodeCount is the number of nodes MultiNodeServerSuite starts.
const multiNodeCount = 2

// TestMain pulls every image up front, in parallel, before the suites run one
// after another.
func TestMain(m *testing.M) {
	if err := useShardFromEnv(suites); err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	if err := pullImages(context.Background()); err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	os.Exit(m.Run())
}

// suites are the suites the runners below run, by runner name, so that the shards
// can deal their tests before any runs.
var suites = map[string]any{
	"TestScanBackup":      new(ScanBackupSuite),
	"TestServerBackup":    new(ServerBackupSuite),
	"TestServerMultiNode": &MultiNodeServerSuite{ServerClusterSuite{nodeCount: multiNodeCount}},
}

func TestScanBackup(t *testing.T) {
	suite.Run(t, suites["TestScanBackup"].(*ScanBackupSuite))
}

func TestServerBackup(t *testing.T) {
	suite.Run(t, suites["TestServerBackup"].(*ServerBackupSuite))
}

func TestServerMultiNode(t *testing.T) {
	suite.Run(t, suites["TestServerMultiNode"].(*MultiNodeServerSuite))
}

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
	"time"

	as "github.com/aerospike/aerospike-client-go/v8"
	"github.com/aerospike/backup-go"
	"github.com/stretchr/testify/suite"
)

// backupTimeout bounds how long a test waits for one backup to finish.
const backupTimeout = 30 * time.Second

// Suite is what every e2e suite embeds: a client connected to the Aerospike node
// under test, the backup client built on it, and every helper in this package.
type Suite struct {
	suite.Suite

	// client is connected to the node, for seeding and checking data.
	client *as.Client
	// backupClient is the library under test, on top of client.
	backupClient *backup.Client
}

// PlainClusterSuite backs up from one Aerospike node with security off, started
// once for the whole suite. Use it when the cluster is not what is under test.
//
// All tests share the one namespace, so they must not call T().Parallel().
type PlainClusterSuite struct {
	Suite
}

// SetupSuite starts the shared Aerospike node.
func (s *PlainClusterSuite) SetupSuite() {
	s.skipSuiteOfOtherShards()
	s.Require().NoError(pulled())
	s.startAerospike()
}

// SetupTest hands every test empty namespaces.
func (s *PlainClusterSuite) SetupTest() {
	s.skipOtherShards()
	s.truncateNamespace(namespace)
	s.truncateNamespace(mappedNamespace)
}

// truncateNamespace deletes every record in ns. Indexes and UDFs are not records:
// tests that create them remove them on cleanup.
func (s *Suite) truncateNamespace(ns string) {
	s.Require().NoError(s.client.Truncate(nil, ns, "", nil))
}

// eventually calls check every interval until it returns true, and reports whether
// it did so within timeout. It stops early, returning false, when the test ends.
func (s *Suite) eventually(timeout, interval time.Duration, check func() bool) bool {
	ctx := s.T().Context()
	deadline := time.After(timeout)

	for {
		if check() {
			return true
		}

		select {
		case <-ctx.Done():
			return false
		case <-deadline:
			return false
		case <-time.After(interval):
		}
	}
}

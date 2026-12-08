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
	"log/slog"

	as "github.com/aerospike/aerospike-client-go/v8"
	"github.com/aerospike/backup-go"
	"github.com/testcontainers/testcontainers-go"
	tcAerospike "github.com/testcontainers/testcontainers-go/modules/aerospike"
)

// startAerospike starts a stock EE node with no security, connects the shared
// Aerospike client to it, and builds the backup client the tests run.
func (s *Suite) startAerospike() {
	ctx := s.T().Context()

	asContainer, err := tcAerospike.Run(ctx, aerospikeImage,
		testcontainers.WithEnv(map[string]string{
			"REPL_FACTOR": "1",
		}),
	)
	// Run can return a container together with an error (it started, then failed
	// its wait strategy): register it first so it is not left running.
	if asContainer != nil {
		s.terminateOnCleanup(asContainer, "aerospike")
	}

	s.Require().NoError(err)

	host, err := asContainer.Host(ctx)
	s.Require().NoError(err)

	port, err := asContainer.MappedPort(ctx, "3000/tcp")
	s.Require().NoError(err)

	client, asErr := as.NewClient(host, int(port.Num()))
	s.Require().NoError(asErr)
	s.T().Cleanup(client.Close)

	backupClient, err := backup.NewClient(client, backup.WithLogger(slog.New(slog.DiscardHandler)))
	s.Require().NoError(err)

	s.client = client
	s.backupClient = backupClient
}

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
	"io"

	"github.com/testcontainers/testcontainers-go"
)

// cleanupContext is for work registered with T().Cleanup: T().Context() is already
// canceled by the time cleanups run, which would make every call in them fail.
func (s *Suite) cleanupContext() context.Context {
	return context.WithoutCancel(s.T().Context())
}

// terminateOnCleanup kills the container when the current test ends, first dumping
// its logs if the test failed.
//
// Nothing in a test container is worth a graceful shutdown, so it is stopped with
// no timeout rather than waiting out Docker's 10s default.
//
// It is registered with T().Cleanup rather than done in a TearDown method because
// testify only registers TearDownSuite after SetupSuite returns: a failure part way
// through setup would otherwise leave the container running.
func (s *Suite) terminateOnCleanup(c testcontainers.Container, name string) {
	t := s.T()
	ctx := s.cleanupContext()

	t.Cleanup(func() {
		if t.Failed() {
			s.logContainer(ctx, c, name)
		}

		if err := c.Terminate(ctx, testcontainers.StopTimeout(0)); err != nil {
			t.Logf("failed to terminate %s container: %v", name, err)
		}
	})
}

func (s *Suite) logContainer(ctx context.Context, c testcontainers.Container, name string) {
	t := s.T()

	logs, err := c.Logs(ctx)
	if err != nil {
		t.Logf("%s logs unavailable: %v", name, err)
		return
	}
	defer func() { _ = logs.Close() }()

	b, _ := io.ReadAll(logs)
	t.Logf("%s logs:\n%s", name, b)
}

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
	"sync"

	"github.com/testcontainers/testcontainers-go"
	"golang.org/x/sync/errgroup"
)

// aerospikeImage is the server the suites back up from. Enterprise, because the
// library supports features only it has; the image's built-in evaluation feature
// key covers a single node. Keep it on the same tag as
// scripts/integration-services.sh and .github/workflows/tests.yml, so CI already
// has it cached.
const aerospikeImage = "aerospike/aerospike-server-enterprise:8.1.2.4"

// testImages is every image the suites start.
var testImages = []string{
	aerospikeImage,
}

// pulled pulls testImages once per process, for the first suite that starts a
// container from them. A process that runs no such suite, such as one running only
// the shard tests, needs no Docker.
var pulled = sync.OnceValue(func() error { return pullImages(context.Background()) })

// pullImages pulls every image in testImages that is not present yet, all at once.
//
// The suites run one after another, so left to testcontainers each image would be
// pulled the first time a suite starts it, inside that suite's timing.
// testcontainers only pulls a missing image, so once these are present it starts
// containers from them directly.
func pullImages(ctx context.Context) error {
	provider, err := testcontainers.NewDockerProvider()
	if err != nil {
		return fmt.Errorf("connect to docker: %w", err)
	}
	defer func() { _ = provider.Close() }()

	group, ctx := errgroup.WithContext(ctx)

	for _, image := range testImages {
		group.Go(func() error {
			if _, err := provider.Client().ImageInspect(ctx, image); err == nil {
				return nil
			}

			if err := provider.PullImage(ctx, image); err != nil {
				return fmt.Errorf("pull %s: %w", image, err)
			}

			return nil
		})
	}

	return group.Wait()
}

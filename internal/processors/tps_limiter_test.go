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

package processors

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/aerospike/backup-go/models"
	"github.com/stretchr/testify/require"
)

func TestTPSLimiter(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		tps  int
		runs int
		want time.Duration
	}{
		// The first token passes immediately, so only runs-1 tokens wait.
		{name: "zero tps", tps: 0, runs: 1000, want: 0},
		{name: "tps 20", tps: 20, runs: 50, want: 2450 * time.Millisecond},
		{name: "tps 500", tps: 500, runs: 2_000, want: 3998 * time.Millisecond},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// The clock of the bubble moves only when the limiter waits, so the duration is exact.
			synctest.Test(t, func(t *testing.T) {
				limiter := NewTPSLimiter(t.Context(), tt.tps)
				start := time.Now()

				for range tt.runs {
					token := models.NewRecordToken(nil, 1, nil)
					got, err := limiter.Process(token)
					require.NoError(t, err, "process should not fail")
					require.Same(t, token, got, "process should return the same token instance")
				}

				require.Equal(t, tt.want, time.Since(start))
			})
		})
	}
}

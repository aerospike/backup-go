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

package aerospike

import (
	"errors"
	"testing"

	"github.com/aerospike/backup-go/models"
	"github.com/stretchr/testify/require"
)

func TestRetryWrite(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		failures    int
		shouldRetry func(error) bool
		wantRetries uint64
		wantErr     bool
	}{
		"a write that passes at once is not counted": {
			failures:    0,
			wantRetries: 0,
		},
		"each retry is counted, whatever the failure": {
			failures:    2,
			wantRetries: 2,
		},
		"an attempt no retry follows is not counted": {
			failures:    5,
			wantRetries: 3,
			wantErr:     true,
		},
		"a failure the policy refuses is not retried or counted": {
			failures:    1,
			shouldRetry: func(error) bool { return false },
			wantRetries: 0,
			wantErr:     true,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			policy := models.NewRetryPolicy(0, 1, 3, tt.shouldRetry)
			stats := models.NewRestoreStats()
			attempts := 0

			err := retryWrite(t.Context(), policy, stats, func() error {
				attempts++
				if attempts <= tt.failures {
					return errors.New("write failed")
				}

				return nil
			})

			require.Equal(t, tt.wantErr, err != nil)
			require.Equal(t, tt.wantRetries, stats.GetRetryPolicyAttempts())
		})
	}
}

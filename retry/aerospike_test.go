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

package retry

import (
	"errors"
	"fmt"
	"testing"

	a "github.com/aerospike/aerospike-client-go/v8"
	atypes "github.com/aerospike/aerospike-client-go/v8/types"
	"github.com/aerospike/backup-go/errclass"
	"github.com/aerospike/backup-go/models"
	"github.com/aerospike/backup-go/pkg/asinfo"
	"github.com/stretchr/testify/require"
)

// asFailure builds a failure shaped the way the library reports one from the
// Aerospike client: the class marks where it came from, and the client's own
// error stays in the chain.
func asFailure(code atypes.ResultCode) error {
	return fmt.Errorf("%w: failed to read record: %w", errclass.ErrAerospike, asError(code))
}

// asError builds the error the Aerospike client reports for one record of a batch.
func asError(code atypes.ResultCode) error {
	return &a.AerospikeError{ResultCode: code}
}

func TestAerospike(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		err  error
		want bool
	}{
		"an unclassified failure is retried": {
			err:  errors.New("connection reset by peer"),
			want: true,
		},
		"a timeout from the cluster is retried": {
			err:  asFailure(atypes.TIMEOUT),
			want: true,
		},
		"a cluster without a reachable node is retried": {
			err:  fmt.Errorf("wrapped: %w", asinfo.ErrNoNode),
			want: true,
		},
		"a refusal the server also gives while the cluster settles is retried": {
			err:  asFailure(atypes.FAIL_FORBIDDEN),
			want: true,
		},
		"a namespace missing from the client's partition map is retried": {
			err:  asFailure(atypes.INVALID_NAMESPACE),
			want: true,
		},
		"a request over the user's rate quota is retried": {
			err:  asFailure(atypes.QUOTA_EXCEEDED),
			want: true,
		},
		"a failure without a result code that an inner retry loop ruled out is retried": {
			err:  fmt.Errorf("failed after 1 attempt(s): %w: %w", models.ErrNotRetryable, errors.New("NoSuchUpload")),
			want: true,
		},
		"a batch whose records all fail with passing failures is retried": {
			err:  errors.Join(asError(atypes.TIMEOUT), asError(atypes.DEVICE_OVERLOAD)),
			want: true,
		},
		"an info command some nodes do not know the job of and one times out on is retried": {
			err: errors.Join(fmt.Errorf("node A: %w", errclass.ErrNotFound),
				fmt.Errorf("node B: %w", asError(atypes.TIMEOUT))),
			want: true,
		},
		"a batch with one permanent failure among passing ones is not retried": {
			err:  errors.Join(asError(atypes.RECORD_TOO_BIG), asError(atypes.TIMEOUT)),
			want: false,
		},
		"a batch with one permanent failure is not retried when its error is wrapped": {
			err: fmt.Errorf("failed after 4 attempt(s): %w",
				errors.Join(asError(atypes.RECORD_TOO_BIG), asError(atypes.TIMEOUT))),
			want: false,
		},
		"a batch with one permanent failure is not retried whatever the order": {
			err: fmt.Errorf("failed after 4 attempt(s): %w",
				errors.Join(asError(atypes.TIMEOUT), asError(atypes.RECORD_TOO_BIG))),
			want: false,
		},
		"a permanent failure joined with one without a result code is not retried": {
			err:  errors.Join(errors.New("connection reset by peer"), asFailure(atypes.PARAMETER_ERROR)),
			want: false,
		},
		"a batch whose records all fail permanently is not retried when its error is wrapped": {
			err: fmt.Errorf("%w: failed to write batch: %w", errclass.ErrAerospike,
				fmt.Errorf("failed after 1 attempt(s): %w",
					errors.Join(asError(atypes.RECORD_TOO_BIG), asError(atypes.KEY_MISMATCH)))),
			want: false,
		},
		"an operation the configuration forbids is not retried": {
			err:  asFailure(atypes.ALWAYS_FORBIDDEN),
			want: false,
		},
		"an Enterprise feature on a server without it is not retried": {
			err:  asFailure(atypes.ENTERPRISE_ONLY),
			want: false,
		},
		"a feature the answering node does not support is retried": {
			err:  asFailure(atypes.UNSUPPORTED_FEATURE),
			want: true,
		},
		"a malformed request is not retried": {
			err:  asFailure(atypes.PARAMETER_ERROR),
			want: false,
		},
		"a record too big is not retried": {
			err:  asError(atypes.RECORD_TOO_BIG),
			want: false,
		},
		"a request the user has no role for is not retried": {
			err:  asFailure(atypes.ROLE_VIOLATION),
			want: false,
		},
		"a request on a connection that never logged in is not retried": {
			err:  asFailure(atypes.NOT_AUTHENTICATED),
			want: false,
		},
		"a request from an address the user may not connect from is not retried": {
			err:  asFailure(atypes.NOT_WHITELISTED),
			want: false,
		},
		"a batch whose records all fail permanently is not retried": {
			err:  errors.Join(asError(atypes.RECORD_TOO_BIG), asError(atypes.KEY_MISMATCH)),
			want: false,
		},
		"invalid config is not retried": {
			err:  fmt.Errorf("wrapped: %w", errclass.ErrInvalidConfig),
			want: false,
		},
		"corrupt data is not retried": {
			err:  fmt.Errorf("wrapped: %w", errclass.ErrCorruptData),
			want: false,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tt.want, Aerospike(tt.err))
		})
	}
}

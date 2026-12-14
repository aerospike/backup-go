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

package storage

import (
	"errors"
	"fmt"
	"net/http"
	"testing"

	"cloud.google.com/go/storage"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/googleapi"
)

func TestRetryable(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		err  error
		want bool
	}{
		"a dropped connection is retried": {
			err:  errors.New("read tcp: connection reset by peer"),
			want: true,
		},
		"a refusal that may lift once credentials or permissions settle is retried": {
			err:  &googleapi.Error{Code: http.StatusForbidden},
			want: true,
		},
		"a request over the rate limit is retried": {
			err:  &googleapi.Error{Code: http.StatusTooManyRequests},
			want: true,
		},
		"an upload to a deleted bucket is not retried": {
			err:  fmt.Errorf("failed to write: %w", &googleapi.Error{Code: http.StatusNotFound}),
			want: false,
		},
		"a read of a deleted object, as the storage client reports it, is not retried": {
			err:  fmt.Errorf("%w: %w", storage.ErrObjectNotExist, &googleapi.Error{Code: http.StatusNotFound}),
			want: false,
		},
		"a missing bucket, as a gRPC storage client reports it, is not retried": {
			err:  fmt.Errorf("%w: %w", storage.ErrBucketNotExist, errors.New("rpc error: code = NotFound")),
			want: false,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tt.want, Retryable(tt.err))
		})
	}
}

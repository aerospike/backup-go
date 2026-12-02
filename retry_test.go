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

package backup

import (
	"errors"
	"fmt"
	"net/http"
	"testing"

	a "github.com/aerospike/aerospike-client-go/v8"
	atypes "github.com/aerospike/aerospike-client-go/v8/types"
	"github.com/aerospike/backup-go/models"
	"github.com/aerospike/backup-go/pkg/asinfo"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/stretchr/testify/require"
)

// asFailure builds a failure shaped the way the library reports one from the
// Aerospike client: the class marks where it came from, and the client's own
// error stays in the chain.
func asFailure(code atypes.ResultCode) error {
	return fmt.Errorf("%w: failed to read record: %w", ErrAerospike, asError(code))
}

// asError builds the error the Aerospike client reports for one record of a batch.
func asError(code atypes.ResultCode) error {
	return &a.AerospikeError{ResultCode: code}
}

// s3Failure builds a failed UploadPart the way the AWS SDK reports one.
func s3Failure(status int, code string) error {
	return &smithy.OperationError{
		ServiceID:     "S3",
		OperationName: "UploadPart",
		Err: &awshttp.ResponseError{
			ResponseError: &smithyhttp.ResponseError{
				Response: &smithyhttp.Response{Response: &http.Response{StatusCode: status}},
				Err:      &smithy.GenericAPIError{Code: code},
			},
		},
	}
}

// errNoSuchUpload is how S3 answers a part uploaded to a multipart upload that was aborted.
var errNoSuchUpload = s3Failure(http.StatusNotFound, "NoSuchUpload")

func TestRetryableAerospike(t *testing.T) {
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
		"a failure an inner retry loop ruled out is retried by the loop around it": {
			err:  fmt.Errorf("failed after 1 attempt(s): %w: %w", models.ErrNotRetryable, errNoSuchUpload),
			want: true,
		},
		"a batch with one passing failure among permanent ones is retried": {
			err:  errors.Join(asError(atypes.RECORD_TOO_BIG), asError(atypes.TIMEOUT)),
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
			err:  fmt.Errorf("wrapped: %w", ErrInvalidConfig),
			want: false,
		},
		"corrupt data is not retried": {
			err:  fmt.Errorf("wrapped: %w", ErrCorruptData),
			want: false,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tt.want, RetryableAerospike(tt.err))
		})
	}
}

func TestRetryableS3(t *testing.T) {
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
			err:  s3Failure(http.StatusForbidden, "AccessDenied"),
			want: true,
		},
		"a part of an aborted multipart upload is not retried": {
			err:  errNoSuchUpload,
			want: false,
		},
		"a part sent to a deleted bucket is not retried": {
			err:  s3Failure(http.StatusNotFound, "NoSuchBucket"),
			want: false,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tt.want, RetryableS3(tt.err))
		})
	}
}

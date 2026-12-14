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

package s3

import (
	"errors"
	"fmt"
	"net/http"
	"testing"

	"github.com/aerospike/backup-go/models"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/stretchr/testify/require"
)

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
			err:  s3Failure(http.StatusForbidden, "AccessDenied"),
			want: true,
		},
		"a part of an aborted multipart upload is not retried": {
			err:  errNoSuchUpload,
			want: false,
		},
		"a 404 an inner retry loop already ruled out is not retried": {
			err:  fmt.Errorf("failed after 1 attempt(s): %w: %w", models.ErrNotRetryable, errNoSuchUpload),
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
			require.Equal(t, tt.want, Retryable(tt.err))
		})
	}
}

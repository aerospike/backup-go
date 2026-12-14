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
	"net/http"
	"slices"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	atypes "github.com/aerospike/aerospike-client-go/v8/types"
	"github.com/aerospike/backup-go/errclass"
	"github.com/aerospike/backup-go/pkg/asinfo"
	"google.golang.org/api/googleapi"
)

// nonRetryableClasses are the error classes of input the library rejects, which no attempt changes.
var nonRetryableClasses = []error{
	errclass.ErrInvalidConfig,
	errclass.ErrCorruptData,
	errclass.ErrUnsupported,
}

// permanentResultCodes are the Aerospike result codes of a request or a record
// the cluster refuses the same way on every attempt. UNSUPPORTED_FEATURE is
// left out until it is known to repeat on a cluster under upgrade.
var permanentResultCodes = []atypes.ResultCode{
	atypes.PARAMETER_ERROR, // covers a malformed info payload and an unknown info command
	atypes.BIN_TYPE_ERROR,
	atypes.RECORD_TOO_BIG,
	atypes.KEY_MISMATCH,
	atypes.BIN_NAME_TOO_LONG,
	atypes.ALWAYS_FORBIDDEN,
	atypes.ENTERPRISE_ONLY,
	atypes.NOT_AUTHENTICATED,
	atypes.ROLE_VIOLATION,
	atypes.NOT_WHITELISTED,
}

// RetryableAerospike reports whether another attempt of a failed Aerospike
// operation could come out differently, for use as
// [models.RetryPolicy.ShouldRetry]. Only failures known to repeat are ruled
// out: a needless retry costs time, while a skipped one fails the job.
func RetryableAerospike(err error) bool {
	if slices.ContainsFunc(nonRetryableClasses, func(class error) bool { return errors.Is(err, class) }) {
		return false
	}

	codes := resultCodes(err)

	return len(codes) == 0 || slices.ContainsFunc(codes, func(code atypes.ResultCode) bool {
		return !slices.Contains(permanentResultCodes, code)
	})
}

// resultCodes returns the Aerospike result code of each failure err joins,
// wherever in its chain the join is.
func resultCodes(err error) []atypes.ResultCode {
	for e := err; e != nil; {
		//nolint:errorlint // Unwraps by hand to find a join, which errors.As walks past.
		switch u := e.(type) {
		case interface{ Unwrap() []error }:
			joined := u.Unwrap()
			codes := make([]atypes.ResultCode, 0, len(joined))

			for _, failure := range joined {
				codes = append(codes, resultCodes(failure)...)
			}

			if len(codes) > 0 {
				return codes
			}

			e = nil
		case interface{ Unwrap() error }:
			e = u.Unwrap()
		default:
			e = nil
		}
	}

	if code, ok := asinfo.ResultCode(err); ok {
		return []atypes.ResultCode{code}
	}

	return nil
}

// RetryableS3 reports whether another attempt of a failed S3 request could come
// out differently, for use as the ShouldRetry of the policy passed to the S3
// reader and writer. Only 404 is ruled out: the multipart upload or bucket the
// request targets is gone, though a new backup attempt starts another upload.
func RetryableS3(err error) bool {
	respErr, ok := errors.AsType[httpStatusError](err)

	return !ok || respErr.HTTPStatusCode() != http.StatusNotFound
}

// httpStatusError is the HTTP response the AWS SDK reports a failed request with.
type httpStatusError interface {
	error
	HTTPStatusCode() int
}

// RetryableAzure reports whether another attempt of a failed Azure Blob
// Storage request could come out differently, for use as the ShouldRetry of
// a policy that retries such requests. Only 404 is ruled out: the container
// or blob the request targets is gone.
func RetryableAzure(err error) bool {
	respErr, ok := errors.AsType[*azcore.ResponseError](err)

	return !ok || respErr.StatusCode != http.StatusNotFound
}

// RetryableGCP reports whether another attempt of a failed Google Cloud
// Storage request could come out differently, for use as the ShouldRetry of
// a policy that retries such requests. Only 404 is ruled out: the bucket or
// object the request targets is gone. It reads the answer of an HTTP storage
// client; a failure of a gRPC one is always retried.
func RetryableGCP(err error) bool {
	apiErr, ok := errors.AsType[*googleapi.Error](err)

	return !ok || apiErr.Code != http.StatusNotFound
}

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

	atypes "github.com/aerospike/aerospike-client-go/v8/types"
	"github.com/aerospike/backup-go/errclass"
	"github.com/aerospike/backup-go/pkg/asinfo"
)

// nonRetryableClasses are the error classes of input the library rejects,
// which no attempt changes. ErrNotFound is not among them, as it also reports
// a cluster without a reachable node.
var nonRetryableClasses = []error{
	errclass.ErrInvalidConfig,
	errclass.ErrCorruptData,
	errclass.ErrUnsupported,
}

// permanentResultCodes are the Aerospike result codes of a request or a record
// the cluster refuses the same way on every attempt. PARAMETER_ERROR also
// covers a malformed info payload, an unknown info command and a filter
// expression the server cannot parse. Codes that also report a passing state
// are not among them: FAIL_FORBIDDEN, which the server answers while a command
// waits for the principal, and INVALID_NAMESPACE, which the client reports
// while its partition map is empty.
var permanentResultCodes = []atypes.ResultCode{
	atypes.PARAMETER_ERROR,
	atypes.BIN_TYPE_ERROR,
	atypes.RECORD_TOO_BIG,
	atypes.KEY_MISMATCH,
	atypes.BIN_NAME_TOO_LONG,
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

// resultCodes returns the Aerospike result code of each failure err joins, such
// as the records of a batch write, so that one passing failure among them keeps
// the batch retryable.
func resultCodes(err error) []atypes.ResultCode {
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		errs := joined.Unwrap()
		codes := make([]atypes.ResultCode, 0, len(errs))

		for _, e := range errs {
			codes = append(codes, resultCodes(e)...)
		}

		return codes
	}

	if code, ok := asinfo.ResultCode(err); ok {
		return []atypes.ResultCode{code}
	}

	return nil
}

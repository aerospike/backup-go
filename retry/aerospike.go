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

// Package retry holds ready-made predicates for
// [github.com/aerospike/backup-go/models.RetryPolicy.ShouldRetry], one per
// kind of failure: [Aerospike] for operations on a cluster, and [S3], [Azure]
// and [GCP] for requests to a cloud storage.
//
// Each rules out only failures known to repeat, as a needless retry costs
// time, while a skipped one fails the job.
package retry

import (
	"errors"
	"slices"

	atypes "github.com/aerospike/aerospike-client-go/v8/types"
	"github.com/aerospike/backup-go/errclass"
	"github.com/aerospike/backup-go/pkg/asinfo"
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

// Aerospike reports whether another attempt of a failed Aerospike operation,
// an info command or a record read or write, could come out differently, for
// use as [models.RetryPolicy.ShouldRetry]. Only failures known to repeat are
// ruled out: a needless retry costs time, while a skipped one fails the job.
func Aerospike(err error) bool {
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

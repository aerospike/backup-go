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
	"net/http"

	"cloud.google.com/go/storage"
	"google.golang.org/api/googleapi"
)

// Retryable reports whether another attempt of a failed Google Cloud Storage
// request could come out differently, for use as the ShouldRetry of a policy
// that retries such requests. Only a missing bucket or object is ruled out: an
// answer of 404, or the errors the storage client reports one with.
func Retryable(err error) bool {
	if errors.Is(err, storage.ErrBucketNotExist) || errors.Is(err, storage.ErrObjectNotExist) {
		return false
	}

	apiErr, ok := errors.AsType[*googleapi.Error](err)

	return !ok || apiErr.Code != http.StatusNotFound
}

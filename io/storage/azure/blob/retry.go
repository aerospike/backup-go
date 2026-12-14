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

package blob

import (
	"errors"
	"net/http"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
)

// Retryable reports whether another attempt of a failed Azure Blob Storage
// request could come out differently, for use as the ShouldRetry of a policy
// that retries such requests. Only 404 is ruled out: the container or blob the
// request targets is gone.
func Retryable(err error) bool {
	respErr, ok := errors.AsType[*azcore.ResponseError](err)

	return !ok || respErr.StatusCode != http.StatusNotFound
}

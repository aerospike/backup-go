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

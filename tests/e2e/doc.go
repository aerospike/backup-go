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

//go:build integration

// Package e2e holds the end-to-end tests of the backup library: backup-go runs
// in-process against a real Aerospike node that the tests start themselves in a
// Docker container, and writes real backup files. A test that needs no container
// is a unit test and belongs next to the code it tests.
//
// Unlike the root package's integration tests, nothing here needs
// `make integration-up`: Docker running is enough. Each suite starts its own
// node on a host port Docker picks, so these tests never touch a server on
// 127.0.0.1:3000 and can run at the same time as the other packages.
//
// The *_test.go files are the tests. suite_test.go declares the suites and their
// runners; every other *_test.go file declares Test* methods, each with a doc
// comment saying what it checks, and the helpers only its tests use. README.md
// lists the tests.
//
// The other files are the infrastructure the tests run on:
//
//	suite.go       Suite, the base every suite embeds, and PlainClusterSuite,
//	               which shares one plain Aerospike node
//	names.go       the fixed names the tests use (namespace, sets, bins, …)
//	seed.go        writes the records, indexes and UDFs a test backs up
//	backup.go      runs a backup through the library into local storage
//	scanrestore.go restores a backup through the library, and reads the node's records
//	files.go       reads a backup back from disk with the ASB decoder
//	assert.go      assertions on what a backup holds
//	aerospike.go   the plain Aerospike node shared by a suite, and connecting to a node;
//	               its configuration is testdata/scan_aerospike.template.conf
//	serverbuild.go ServerClusterSuite: one node of a server build with server-side
//	               backup, started from an image or a local asd; skipped without one
//	servercluster.go  a cluster of several such nodes on a Docker network of their own
//	serverjobs.go  starting, polling and finishing server backup jobs, and the lister
//	serverrestore.go  starting and following server restore jobs the way ABS does
//	serverdata.go  writing and reading the server node's records, and S3 objects
//	minio.go       S3 (MinIO), reached by the node and the tests alike
//	containers.go  container lifecycle shared by the above
//	images.go      every image the suites use, pulled in parallel by the first suite to start one
//	shard.go       splitting the tests over processes run at once (BACKUP_GO_E2E_SHARD)
package e2e

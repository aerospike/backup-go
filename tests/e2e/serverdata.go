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

package e2e

import (
	"bytes"
	"encoding/hex"
	"errors"
	"io"
	"maps"

	as "github.com/aerospike/aerospike-client-go/v8"
	"github.com/aws/aws-sdk-go-v2/aws"
	awsS3 "github.com/aws/aws-sdk-go-v2/service/s3"
)

// namespaceRecords returns every record of set in ns, by hex digest. Integer bins
// are read back as int64, the type seedRecords writes, so the result compares equal to
// seeded records.
func (s *ServerClusterSuite) namespaceRecords(ns, set string) map[string]as.BinMap {
	s.T().Helper()

	recordset, err := s.client.ScanAll(nil, ns, set)
	s.Require().NoError(err)

	records := make(map[string]as.BinMap)

	for result := range recordset.Results() {
		s.Require().NoError(result.Err)

		bins := make(as.BinMap, len(result.Record.Bins))
		for name, value := range result.Record.Bins {
			if i, ok := value.(int); ok {
				value = int64(i)
			}

			bins[name] = value
		}

		records[hex.EncodeToString(result.Record.Key.Digest())] = bins
	}

	return records
}

// assertNamespaceHolds checks that set in serverNamespace holds exactly want, with the
// bins each record was written with.
func (s *ServerClusterSuite) assertNamespaceHolds(set string, want []seededRecord) {
	s.T().Helper()

	wantBins := make(map[string]as.BinMap, len(want))
	for _, r := range want {
		wantBins[hex.EncodeToString(r.key.Digest())] = r.bins
	}

	s.Equal(wantBins, s.namespaceRecords(serverNamespace, set))
}

// objectKeys returns the keys of the objects in s3Bucket under prefix.
func (s *ServerClusterSuite) objectKeys(prefix string) []string {
	ctx := s.T().Context()

	var keys []string

	paginator := awsS3.NewListObjectsV2Paginator(s.s3, &awsS3.ListObjectsV2Input{
		Bucket: aws.String(s3Bucket),
		Prefix: aws.String(prefix),
	})
	for paginator.HasMorePages() {
		page, err := paginator.NextPage(ctx)
		s.Require().NoError(err)

		for _, object := range page.Contents {
			keys = append(keys, aws.ToString(object.Key))
		}
	}

	return keys
}

// putObject writes body to key in s3Bucket.
func (s *ServerClusterSuite) putObject(key string, body []byte) {
	ctx := s.T().Context()

	_, err := s.s3.PutObject(ctx, &awsS3.PutObjectInput{
		Bucket: aws.String(s3Bucket),
		Key:    aws.String(key),
		Body:   bytes.NewReader(body),
	})
	s.Require().NoError(err)
}

// getObject returns the body of the object key in s3Bucket.
func (s *ServerClusterSuite) getObject(key string) []byte {
	ctx := s.T().Context()

	out, err := s.s3.GetObject(ctx, &awsS3.GetObjectInput{
		Bucket: aws.String(s3Bucket),
		Key:    aws.String(key),
	})
	s.Require().NoError(err)

	defer out.Body.Close()

	body, err := io.ReadAll(out.Body)
	s.Require().NoError(err)

	return body
}

// recordGet returns the record under key in set of serverNamespace, or nil when there
// is none.
func (s *ServerClusterSuite) recordGet(set string, key int) *as.Record {
	s.T().Helper()

	asKey, err := as.NewKey(serverNamespace, set, key)
	s.Require().NoError(err)

	record, err := s.client.Get(nil, asKey)
	if errors.Is(err, as.ErrKeyNotFound) {
		return nil
	}

	s.Require().NoError(err)

	return record
}

// putRecord writes bins under key in set of serverNamespace.
func (s *ServerClusterSuite) putRecord(set string, key int, bins as.BinMap) {
	s.T().Helper()

	asKey, err := as.NewKey(serverNamespace, set, key)
	s.Require().NoError(err)
	s.Require().NoError(s.client.Put(nil, asKey, bins))
}

// updateRecords writes a new value into the first n of records, and returns records
// as they are then.
func (s *ServerClusterSuite) updateRecords(records []seededRecord, n int) []seededRecord {
	s.T().Helper()

	updated := append([]seededRecord(nil), records...)

	for i := range updated[:n] {
		bins := maps.Clone(updated[i].bins)

		bins[binValue] = -bins[binValue].(int64) - 1
		updated[i].bins = bins

		s.Require().NoError(s.client.Put(nil, updated[i].key, bins))
	}

	return updated
}

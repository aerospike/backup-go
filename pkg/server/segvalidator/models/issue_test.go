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

package models

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	// testNamespace is the namespace of the issues of the tests.
	testNamespace = "ns1"
	// testManifest is the manifest of the issues of the tests.
	testManifest = "m.json"
)

func TestIssue_JSON(t *testing.T) {
	t.Parallel()

	first := 0

	tests := []struct {
		name string
		give Issue
		want string
	}{
		{
			// The first record of a segment is at index and offset zero,
			// which are written rather than left out.
			name: "record of a segment",
			give: Issue{
				Kind: IssueKindSegment, Stream: "query-stream", Namespace: testNamespace, Segment: "s.seg",
				Manifest: testManifest, RecordIndex: &first, Offset: &first, Error: "broken",
			},
			want: `{"kind":"segment","stream":"query-stream","namespace":"ns1","manifest":"m.json",` +
				`"segment":"s.seg","recordIndex":0,"offset":0,"error":"broken"}`,
		},
		{
			name: "manifest",
			give: Issue{Kind: IssueKindManifest, Namespace: testNamespace, Manifest: testManifest, Error: "unusable"},
			want: `{"kind":"manifest","namespace":"ns1","manifest":"m.json","error":"unusable"}`,
		},
		{
			name: "commit record",
			give: Issue{Kind: IssueKindCommit, CommitRecord: "metadata.json", Error: "aborted"},
			want: `{"kind":"commit","commitRecord":"metadata.json","error":"aborted"}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := json.Marshal(tt.give)
			require.NoError(t, err)
			assert.JSONEq(t, tt.want, string(got))

			var back Issue

			require.NoError(t, json.Unmarshal(got, &back))
			assert.Equal(t, tt.give, back)
		})
	}
}

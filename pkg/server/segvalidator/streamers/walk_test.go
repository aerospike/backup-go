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

package streamers

import (
	"bytes"
	"errors"
	"io"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// failingAfter serves body, then fails with err, as a storage dropping a
// download partway does.
type failingAfter struct {
	body *bytes.Reader
	err  error
}

func (r *failingAfter) Read(p []byte) (int, error) {
	if r.body.Len() == 0 {
		return 0, r.err
	}

	return r.body.Read(p)
}

// A manifest is unusable when its bytes are wrong; a read the storage or the run
// broke off says nothing about the manifest, and is returned as it is.
func TestDecodeManifest_ReadErrors(t *testing.T) {
	t.Parallel()

	const partial = `{"namespace":"ns1","segments":[{"segment_name":"a.seg"`

	tests := []struct {
		name         string
		give         io.Reader
		wantUnusable bool
		wantErr      error
	}{
		{name: "manifest cut short", give: bytes.NewReader([]byte(partial)), wantUnusable: true},
		{name: "manifest that does not parse", give: bytes.NewReader([]byte(`{"segments":[}`)), wantUnusable: true},
		{name: "field of the wrong type", give: bytes.NewReader([]byte(`{"num_records":"x"}`)), wantUnusable: true},
		{
			name:    "storage failing partway",
			give:    &failingAfter{body: bytes.NewReader([]byte(partial)), err: errStorage},
			wantErr: errStorage,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var header manifestHeader

			err := decodeManifest(tt.give, &header, func(manifestSegment) error { return nil })
			require.Error(t, err)
			assert.Equal(t, tt.wantUnusable, errors.Is(err, ErrManifestUnusable), "unusable: %v", err)

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			}
		})
	}
}

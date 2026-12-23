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

package asb

import (
	"bytes"
	"fmt"
	"sync"
	"testing"

	a "github.com/aerospike/aerospike-client-go/v8"
	"github.com/aerospike/backup-go/models"
	"github.com/segmentio/asm/base64"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newTestVectorDims returns a float32 vector with dims distinct elements.
func newTestVectorDims(tb testing.TB, dims int) *a.Vector {
	tb.Helper()

	elements := make([]float32, dims)
	for i := range elements {
		elements[i] = float32(dims + i)
	}

	vector, err := a.NewVectorFloat32(elements)
	require.NoError(tb, err)

	return vector
}

// TestAppendVectorBinReusesBuffers encodes vectors of different sizes in a row,
// so pooled buffers are reused, grown and shrunk. Every line must match the
// encoding of the vector's own bytes.
func TestAppendVectorBinReusesBuffers(t *testing.T) {
	t.Parallel()

	const binName = "vec"

	// Grow, shrink, then grow again.
	dimensions := []int{64, 3, 1536, 8, 65536}

	tests := []struct {
		name    string
		compact bool
	}{
		{name: "base64", compact: false},
		{name: "compact", compact: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			encoder := NewEncoder(NewEncoderConfig("test", tt.compact, true, models.SIndexInfo{}))

			var number [32]byte

			for _, dims := range dimensions {
				vector := newTestVectorDims(t, dims)
				wire := vector.Bytes()

				want := fmt.Appendf(nil, "- V! %s %d %s\n", binName, len(wire), wire)
				if !tt.compact {
					encoded := base64.StdEncoding.EncodeToString(wire)
					want = fmt.Appendf(nil, "- V %s %d %s\n", binName, len(encoded), encoded)
				}

				got, err := encoder.appendVectorBin(nil, binName, vector, &number)
				require.NoError(t, err)
				assert.Equal(t, want, got, "dims=%d", dims)
			}
		})
	}
}

// TestAppendVectorBinConcurrent shares one encoder between goroutines, as parallel
// writers do. A serialization buffer shared by mistake would mix their vectors.
func TestAppendVectorBinConcurrent(t *testing.T) {
	t.Parallel()

	const (
		binName    = "vec"
		goroutines = 16
		iterations = 200
	)

	encoder := NewEncoder(NewEncoderConfig("test", false, true, models.SIndexInfo{}))
	errCh := make(chan error, goroutines)

	var wg sync.WaitGroup

	for i := range goroutines {
		vector := newTestVectorDims(t, 1000+i)
		encoded := base64.StdEncoding.EncodeToString(vector.Bytes())
		want := fmt.Appendf(nil, "- V %s %d %s\n", binName, len(encoded), encoded)

		wg.Go(func() {
			var (
				number [32]byte
				got    []byte
			)

			for range iterations {
				var err error

				got, err = encoder.appendVectorBin(got[:0], binName, vector, &number)
				if err != nil {
					errCh <- err
					return
				}

				if !bytes.Equal(want, got) {
					errCh <- fmt.Errorf("goroutine %d got another vector", i)
					return
				}
			}
		})
	}

	wg.Wait()
	close(errCh)

	for err := range errCh {
		require.NoError(t, err)
	}
}

// TestAppendVectorBinAllocs checks that encoding a vector produces no garbage.
// It is not parallel, because AllocsPerRun counts the allocations of the process.
func TestAppendVectorBinAllocs(t *testing.T) {
	vector := newTestVectorDims(t, 1536)

	tests := []struct {
		name    string
		compact bool
	}{
		{name: "base64", compact: false},
		{name: "compact", compact: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			encoder := NewEncoder(NewEncoderConfig("test", tt.compact, true, models.SIndexInfo{}))
			dst := make([]byte, 0, 2*len(vector.Bytes()))

			var (
				number [32]byte
				err    error
			)

			// The race detector makes sync.Pool drop some buffers, so the average
			// is taken over many runs: AllocsPerRun rounds it down.
			allocs := testing.AllocsPerRun(1000, func() {
				_, err = encoder.appendVectorBin(dst, "vec", vector, &number)
			})

			require.NoError(t, err)
			assert.Zero(t, allocs)
		})
	}
}

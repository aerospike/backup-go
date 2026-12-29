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
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ============================================================================
// Unit Tests for _readIntegerDirect
// ============================================================================

func TestReadSignedInt(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		input   string
		delim   byte
		want    int64
		wantErr bool
	}{
		// Positive cases
		{
			name:    "positive zero",
			input:   "0\n",
			delim:   '\n',
			want:    0,
			wantErr: false,
		},
		{
			name:    "positive one",
			input:   "1\n",
			delim:   '\n',
			want:    1,
			wantErr: false,
		},
		{
			name:    "positive small int",
			input:   "123\n",
			delim:   '\n',
			want:    123,
			wantErr: false,
		},
		{
			name:    "positive large int",
			input:   "1234567890\n",
			delim:   '\n',
			want:    1234567890,
			wantErr: false,
		},
		{
			name:    "positive max int64",
			input:   "9223372036854775807\n",
			delim:   '\n',
			want:    math.MaxInt64,
			wantErr: false,
		},
		{
			name:    "negative one",
			input:   "-1\n",
			delim:   '\n',
			want:    -1,
			wantErr: false,
		},
		{
			name:    "negative small int",
			input:   "-123\n",
			delim:   '\n',
			want:    -123,
			wantErr: false,
		},
		{
			name:    "negative large int",
			input:   "-1234567890\n",
			delim:   '\n',
			want:    -1234567890,
			wantErr: false,
		},
		{
			name:    "negative min int64",
			input:   "-9223372036854775808\n",
			delim:   '\n',
			want:    math.MinInt64,
			wantErr: false,
		},
		{
			name:    "different delimiter",
			input:   "42 rest",
			delim:   ' ',
			want:    42,
			wantErr: false,
		},
		// Negative cases
		{
			name:    "empty input",
			input:   "\n",
			delim:   '\n',
			want:    0,
			wantErr: true,
		},
		{
			name:    "invalid character in middle",
			input:   "12a3\n",
			delim:   '\n',
			want:    0,
			wantErr: true,
		},
		{
			name:    "invalid character at start",
			input:   "abc\n",
			delim:   '\n',
			want:    0,
			wantErr: true,
		},
		{
			name:    "double negative",
			input:   "--123\n",
			delim:   '\n',
			want:    0,
			wantErr: true,
		},
		{
			name:    "negative in middle",
			input:   "12-3\n",
			delim:   '\n',
			want:    0,
			wantErr: true,
		},
		{
			name:    "missing delimiter (EOF)",
			input:   "123",
			delim:   '\n',
			want:    0,
			wantErr: true,
		},
		{
			name:    "only negative sign",
			input:   "-\n",
			delim:   '\n',
			want:    0,
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			reader := newCountingReader(strings.NewReader(tt.input), "test")
			got, err := readSignedInt(reader, tt.delim)
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, tt.want, got)
		})
	}
}

// ============================================================================
// Unit Tests for _readSizeDirect
// ============================================================================

func TestReadUnsignedInt(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		input   string
		delim   byte
		want    uint32
		wantErr bool
	}{
		// Positive cases
		{
			name:    "zero",
			input:   "0\n",
			delim:   '\n',
			want:    0,
			wantErr: false,
		},
		{
			name:    "one",
			input:   "1\n",
			delim:   '\n',
			want:    1,
			wantErr: false,
		},
		{
			name:    "small size",
			input:   "123\n",
			delim:   '\n',
			want:    123,
			wantErr: false,
		},
		{
			name:    "large size",
			input:   "1234567890\n",
			delim:   '\n',
			want:    1234567890,
			wantErr: false,
		},
		{
			name:    "max uint32",
			input:   "4294967295\n",
			delim:   '\n',
			want:    math.MaxUint32,
			wantErr: false,
		},
		{
			name:    "different delimiter",
			input:   "42 rest",
			delim:   ' ',
			want:    42,
			wantErr: false,
		},
		// Negative cases
		{
			name:    "empty input",
			input:   "\n",
			delim:   '\n',
			want:    0,
			wantErr: true,
		},
		{
			name:    "negative number",
			input:   "-123\n",
			delim:   '\n',
			want:    0,
			wantErr: true,
		},
		{
			name:    "invalid character in middle",
			input:   "12a3\n",
			delim:   '\n',
			want:    0,
			wantErr: true,
		},
		{
			name:    "invalid character at start",
			input:   "abc\n",
			delim:   '\n',
			want:    0,
			wantErr: true,
		},
		{
			name:    "overflow uint32",
			input:   fmt.Sprintf("%d\n", uint64(math.MaxUint32)+1),
			delim:   '\n',
			want:    math.MaxUint32,
			wantErr: true,
		},
		{
			name:    "large overflow",
			input:   "99999999999999999999\n",
			delim:   '\n',
			want:    math.MaxUint32,
			wantErr: true,
		},
		{
			name:    "missing delimiter (EOF)",
			input:   "123",
			delim:   '\n',
			want:    0,
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			reader := newCountingReader(strings.NewReader(tt.input), "test")
			got, err := readUnsignedInt(reader, tt.delim)
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, tt.want, got)
		})
	}
}

// ============================================================================
// Benchmarks
// ============================================================================

func BenchmarkIntegerParsing(b *testing.B) {
	inputs := []struct {
		name  string
		value string
	}{
		{"Small", "123\n"},
		{"Medium", "1234567890\n"},
		{"Large", "9223372036854775807\n"},
		{"Negative", "-9223372036854775808\n"},
	}

	for _, input := range inputs {
		b.Run(input.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()

			for i := 0; i < b.N; i++ {
				reader := newCountingReader(strings.NewReader(input.value), "test")
				_, err := readSignedInt(reader, '\n')
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkSizeParsing(b *testing.B) {
	inputs := []struct {
		name  string
		value string
	}{
		{"Small", "123\n"},
		{"Medium", "1234567\n"},
		{"Large", "4294967295\n"},
	}

	for _, input := range inputs {
		b.Run(input.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()

			for i := 0; i < b.N; i++ {
				reader := newCountingReader(strings.NewReader(input.value), "test")
				_, err := readUnsignedInt(reader, '\n')
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

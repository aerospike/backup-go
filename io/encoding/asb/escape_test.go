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
	"testing"
)

func TestEscapeASB(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected []byte
	}{
		{
			name:     "Empty string",
			input:    "",
			expected: []byte(""),
		},
		{
			name:     "No special characters",
			input:    "Aerospike",
			expected: []byte("Aerospike"),
		},
		{
			name:     "Only spaces",
			input:    "  ",
			expected: []byte(`\ \ `),
		},
		{
			name:     "Start with special",
			input:    " name",
			expected: []byte(`\ name`),
		},
		{
			name:     "End with special",
			input:    "name\n",
			expected: []byte("name\\\n"),
		},
		{
			name:     "Backslash only",
			input:    "\\",
			expected: []byte(`\\`),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := appendEscapedDirect(nil, tt.input)
			if !bytes.Equal(got, tt.expected) {
				t.Errorf("expected %q, got %q", tt.expected, got)
			}
		})
	}
}

// --- Benchmarks ---

var (
	cleanStr = "ThisIsAStandardAerospikeKeyName"
	dirtyStr = "Key With Spaces\nAnd\\Backslashes"
	longStr  = "AVeryLongStringThatOnlyNeedsEscapingAtTheVeryEnd "
)

func BenchmarkEscape_Clean(b *testing.B) {
	for b.Loop() {
		appendEscapedDirect(nil, cleanStr)
	}
}

func BenchmarkEscape_Dirty(b *testing.B) {
	for b.Loop() {
		appendEscapedDirect(nil, dirtyStr)
	}
}

func BenchmarkEscape_LongTrailing(b *testing.B) {
	for b.Loop() {
		appendEscapedDirect(nil, longStr)
	}
}

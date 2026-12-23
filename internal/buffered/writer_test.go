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
package buffered

import (
	"bytes"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

var errTest = errors.New("test error")

type sink struct {
	bytes.Buffer
	writes   int
	closed   int
	writeErr error
	closeErr error
}

func (s *sink) Write(p []byte) (int, error) {
	s.writes++
	if s.writeErr != nil {
		return 0, s.writeErr
	}

	return s.Buffer.Write(p)
}

func (s *sink) Close() error {
	s.closed++
	return s.closeErr
}

func TestWriter_CoalescesWritesAndKeepsData(t *testing.T) {
	t.Parallel()

	const bufferSize = 64 * 1024

	s := &sink{}
	w := NewWriter(s, bufferSize)

	var expected []byte

	record := []byte("0123456789")
	for range 20_000 {
		n, err := w.Write(record)
		require.NoError(t, err)
		require.Equal(t, len(record), n)

		expected = append(expected, record...)
	}

	require.NoError(t, w.Close())
	require.Equal(t, expected, s.Bytes())
	require.Equal(t, 1, s.closed)
	require.LessOrEqual(t, s.writes, len(expected)/bufferSize+1)
}

func TestWriter_CloseReportsFlushErrorAndClosesWriter(t *testing.T) {
	t.Parallel()

	s := &sink{writeErr: errTest}
	w := NewWriter(s, 1024)

	_, err := w.WriteString("data")
	require.NoError(t, err)

	require.ErrorIs(t, w.Close(), errTest)
	require.Equal(t, 1, s.closed)
}

func TestWriter_CloseReportsCloseError(t *testing.T) {
	t.Parallel()

	s := &sink{closeErr: errTest}
	w := NewWriter(s, 1024)

	_, err := w.WriteString("data")
	require.NoError(t, err)

	require.ErrorIs(t, w.Close(), errTest)
	require.Equal(t, "data", s.String())
}

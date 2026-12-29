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

// Package buffered adds Close to the buffered writer of the standard library.
package buffered

import (
	"bufio"
	"errors"
	"fmt"
	"io"
)

// Writer is a bufio.Writer that can be closed, as bufio.Writer has no Close method.
// Data is guaranteed to reach the underlying writer only after Close.
type Writer struct {
	*bufio.Writer
	closer io.Closer
}

// NewWriter returns a Writer that passes data to w in blocks of size bytes.
func NewWriter(w io.WriteCloser, size int) *Writer {
	return &Writer{
		Writer: bufio.NewWriterSize(w, size),
		closer: w,
	}
}

// Close flushes the buffer and closes the underlying writer, even if the flush failed.
func (w *Writer) Close() error {
	var flushErr error
	if err := w.Flush(); err != nil {
		flushErr = fmt.Errorf("failed to flush buffer: %w", err)
	}

	return errors.Join(flushErr, w.closer.Close())
}

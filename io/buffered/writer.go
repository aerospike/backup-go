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

// Package buffered coalesces small writes, such as one encoded record each.
package buffered

import (
	"bufio"
	"errors"
	"fmt"
	"io"
)

// bufferSize is big enough to make the cost of a write per record negligible.
const bufferSize = 64 * 1024

// Writer passes data to the underlying writer in large portions.
// Data is guaranteed to reach the underlying writer only after Close.
type Writer struct {
	buf    *bufio.Writer
	writer io.WriteCloser
}

// NewWriter returns a new buffered Writer.
func NewWriter(w io.WriteCloser) *Writer {
	return &Writer{
		buf:    bufio.NewWriterSize(w, bufferSize),
		writer: w,
	}
}

// Write buffers p. An error of the underlying writer can be returned by a later Write or by Close.
func (w *Writer) Write(p []byte) (int, error) {
	return w.buf.Write(p)
}

// Close flushes the buffer and closes the underlying writer, even if the flush failed.
func (w *Writer) Close() error {
	var flushErr error
	if err := w.buf.Flush(); err != nil {
		flushErr = fmt.Errorf("failed to flush buffer: %w", err)
	}

	return errors.Join(flushErr, w.writer.Close())
}

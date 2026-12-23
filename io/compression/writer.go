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

package compression

import (
	"fmt"
	"io"
	"runtime"

	"github.com/aerospike/backup-go/errclass"
	"github.com/klauspost/compress/zstd"
)

type writer struct {
	w          io.WriteCloser
	zstdWriter io.WriteCloser
}

// NewWriter creates a new instance of a compression writer with a given compression level.
// Every Write to it is compressed and passed to an inner writer.
// On Close, both writers are closed.
func NewWriter(w io.WriteCloser, level int) (io.WriteCloser, error) {
	return NewParallelWriter(w, level, 1)
}

// NewParallelWriter is NewWriter for a writer that is one of several working in parallel.
// Parallel is the number of writers used at the same time. When they are enough to load
// all CPUs, each one compresses in the goroutine that calls Write: handing blocks over
// to other goroutines costs CPU and memory, but can't make the compression faster.
// The compressed data doesn't depend on it.
func NewParallelWriter(w io.WriteCloser, level, parallel int) (io.WriteCloser, error) {
	opts := []zstd.EOption{zstd.WithEncoderLevel(zstd.EncoderLevelFromZstd(level))}
	if parallel >= runtime.GOMAXPROCS(0) {
		opts = append(opts, zstd.WithEncoderConcurrency(1))
	}

	zstWriter, err := zstd.NewWriter(w, opts...)
	if err != nil {
		return nil, fmt.Errorf("%w: failed to create zstd writer: %w", errclass.ErrInvalidConfig, err)
	}

	return &writer{
		w:          w,
		zstdWriter: zstWriter,
	}, nil
}

// Write writes the data to the zstd writer.
func (cw *writer) Write(data []byte) (int, error) {
	return cw.zstdWriter.Write(data)
}

// Close closes the zstd writer and the underlying writer.
func (cw *writer) Close() error {
	err := cw.zstdWriter.Close()
	if err != nil {
		return fmt.Errorf("failed to close zstd writer: %w", err)
	}

	return cw.w.Close()
}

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

package backup

import (
	"fmt"
	"io"
	"log/slog"

	"github.com/aerospike/backup-go/internal/logging"
	"github.com/aerospike/backup-go/models"
	"github.com/aerospike/backup-go/pipe"
	"github.com/google/uuid"
)

// statsSetterToken is an interface for setting the stats of a backup job.
type statsSetterToken interface {
	AddUDFs(uint32)
	AddSIndexes(uint32)
}

// tokenStatsWriter is used to count UDFs and SIndexes.
type tokenStatsWriter struct {
	writer pipe.Writer
	stats  statsSetterToken
	logger *slog.Logger
}

func newWriterWithTokenStats(
	writer pipe.Writer,
	stats statsSetterToken,
	logger *slog.Logger,
) *tokenStatsWriter {
	id := uuid.NewString()
	logger = logging.WithWriter(logger, id, logging.WriterTypeTokenStats)
	logger.Debug("created new token stats writer")

	return &tokenStatsWriter{
		writer: writer,
		stats:  stats,
		logger: logger,
	}
}

func (tw *tokenStatsWriter) Write(data *models.Token) (int, error) {
	n, err := tw.writer.Write(data)
	if err != nil {
		return 0, err
	}

	switch data.Type {
	case models.TokenTypeRecord:
	case models.TokenTypeUDF:
		tw.stats.AddUDFs(1)
	case models.TokenTypeSIndex:
		tw.stats.AddSIndexes(1)
	case models.TokenTypeInvalid:
		return 0, fmt.Errorf("%w: invalid token", ErrCorruptData)
	}

	return n, nil
}

func (tw *tokenStatsWriter) Close() error {
	return tw.writer.Close()
}

// tokenWriter satisfies the DataWriter interface.
// It writes the types from the models package as encoded data
// to an io.Writer. It uses an Encoder to encode the data.
type tokenWriter struct {
	encoder   Encoder
	output    io.WriteCloser
	logger    *slog.Logger
	stateInfo *stateInfo
	buf       []byte
}

type stateInfo struct {
	// Channel to send save signal.
	recordsStateChan chan<- models.PartitionFilterSerialized
	// Number of writer.
	n int
	// lastSent is the last filter sent to recordsStateChan.
	lastSent *models.PartitionFilterSerialized
}

func newStateInfo(recordsStateChan chan<- models.PartitionFilterSerialized, n int) *stateInfo {
	return &stateInfo{
		recordsStateChan: recordsStateChan,
		n:                n,
	}
}

// newTokenWriter creates a new tokenWriter.
func newTokenWriter(
	encoder Encoder,
	output io.WriteCloser,
	logger *slog.Logger,
	stateInfo *stateInfo,
) *tokenWriter {
	id := uuid.NewString()
	logger = logging.WithWriter(logger, id, logging.WriterTypeToken)
	logger.Debug("created new token writer")

	return &tokenWriter{
		encoder:   encoder,
		output:    output,
		logger:    logger,
		stateInfo: stateInfo,
	}
}

// Write encodes v and writes it to the output.
func (w *tokenWriter) Write(v *models.Token) (int, error) {
	w.buf = w.buf[:0]

	var err error

	w.buf, err = w.encoder.EncodeToken(v, w.buf)
	if err != nil {
		return 0, fmt.Errorf("failed to encode token: %w", err)
	}

	// All records of a page share one filter, so it is enough to send it once per page.
	if w.stateInfo != nil && v.Filter != nil && v.Filter != w.stateInfo.lastSent {
		// Set a worker number.
		v.Filter.N = w.stateInfo.n
		w.stateInfo.recordsStateChan <- *v.Filter
		w.stateInfo.lastSent = v.Filter
	}

	return w.output.Write(w.buf)
}

// Close releases resources associated with the tokenWriter and ensures the underlying writer is properly closed.
func (w *tokenWriter) Close() error {
	w.logger.Debug("try to close token writer")

	if err := w.output.Close(); err != nil {
		return fmt.Errorf("failed to close token writer: %w", err)
	}

	w.logger.Debug("closed token writer")

	return nil
}

// noCloseWriter wraps an io.Writer and provides a no-op Close method.
// It is used when writing UDF and SIndexes to the first file.
type noCloseWriter struct {
	writer io.Writer
}

// newNoCloseWriter wraps an io.Writer, disabling the Close operation while preserving Write functionality.
func newNoCloseWriter(w io.Writer) io.WriteCloser {
	return &noCloseWriter{
		writer: w,
	}
}

// Write writes bytes to the underlying writer.
func (w *noCloseWriter) Write(p []byte) (n int, err error) {
	return w.writer.Write(p)
}

// Close is a no-op for noCloseWriter.
func (w *noCloseWriter) Close() error {
	return nil
}

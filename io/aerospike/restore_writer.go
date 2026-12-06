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

package aerospike

import (
	"context"
	"fmt"
	"log/slog"

	a "github.com/aerospike/aerospike-client-go/v8"
	atypes "github.com/aerospike/aerospike-client-go/v8/types"
	"github.com/aerospike/backup-go/errclass"
	"github.com/aerospike/backup-go/internal/logging"
	"github.com/aerospike/backup-go/internal/metrics"
	"github.com/aerospike/backup-go/models"
	"github.com/google/uuid"
)

type recordWriter interface {
	writeRecord(record *models.Record) error
	close() error
}

// RestoreWriter satisfies the DataWriter interface.
// It writes the types from the models package to an Aerospike client
// It is used to restore data from a backup.
type RestoreWriter struct {
	*sindexWriter
	*udfWriter
	recordWriter
	logger *slog.Logger
}

// NewRestoreWriter creates a new RestoreWriter.
func NewRestoreWriter(
	ctx context.Context,
	asc dbWriter,
	writePolicy *a.WritePolicy,
	stats *models.RestoreStats,
	logger *slog.Logger,
	useBatchWrites bool,
	batchSize int,
	retryPolicy *models.RetryPolicy,
	rpsCollector *metrics.Collector,
	ignoreRecordError bool,
) *RestoreWriter {
	logger = logging.WithWriter(logger, uuid.NewString(), logging.WriterTypeRestore)
	logger.Debug("created new restore writer",
		slog.Bool("useBatchWrites", useBatchWrites),
		slog.Int("batchSize", batchSize),
		slog.Bool("ignoreRecordError", ignoreRecordError),
	)

	return &RestoreWriter{
		sindexWriter: newSindexWriter(ctx, asc, writePolicy, retryPolicy, logger),
		udfWriter:    newUdfWriter(ctx, asc, writePolicy, retryPolicy, logger),
		recordWriter: newRecordWriter(
			ctx,
			asc,
			writePolicy,
			stats,
			logger,
			useBatchWrites,
			batchSize,
			retryPolicy,
			rpsCollector,
			ignoreRecordError,
		),
		logger: logger,
	}
}

func newRecordWriter(
	ctx context.Context,
	asc dbWriter,
	writePolicy *a.WritePolicy,
	stats *models.RestoreStats,
	logger *slog.Logger,
	useBatchWrites bool,
	batchSize int,
	retryPolicy *models.RetryPolicy,
	rpsCollector *metrics.Collector,
	ignoreRecordError bool,
) recordWriter {
	if useBatchWrites {
		return newBatchRecordWriter(
			ctx,
			asc,
			writePolicy,
			stats,
			retryPolicy,
			rpsCollector,
			batchSize,
			ignoreRecordError,
			logger,
		)
	}

	return newSingleRecordWriter(
		ctx,
		asc,
		writePolicy,
		stats,
		retryPolicy,
		rpsCollector,
		ignoreRecordError,
		logger,
	)
}

// Write writes the types from the models package to an Aerospike DB.
func (rw *RestoreWriter) Write(data *models.Token) (int, error) {
	switch v := any(data).(type) {
	case *models.Token:
		return rw.writeToken(v)
	default:
		return 0, fmt.Errorf("%w: unsupported type: %T", errclass.ErrUnsupported, data)
	}
}

func (rw *RestoreWriter) writeToken(token *models.Token) (int, error) {
	switch token.Type {
	case models.TokenTypeRecord:
		return int(token.Size), rw.writeRecord(token.Record)
	case models.TokenTypeUDF:
		return int(token.Size), rw.writeUDF(token.UDF)
	case models.TokenTypeSIndex:
		return int(token.Size), rw.writeSecondaryIndex(token.SIndex)
	case models.TokenTypeInvalid:
		return 0, fmt.Errorf("%w: invalid token", errclass.ErrCorruptData)
	default:
		return 0, fmt.Errorf("%w: unsupported token type", errclass.ErrUnsupported)
	}
}

// Close satisfies the pipe.Writer interface.
func (rw *RestoreWriter) Close() error {
	rw.logger.Debug("close restore writer")
	return rw.close()
}

func isNilOrAcceptableError(err a.Error) bool {
	return err == nil || err.Matches(atypes.GENERATION_ERROR, atypes.KEY_EXISTS_ERROR)
}

// retryWrite runs write under policy, which decides whether a failed attempt
// is retried, and counts each attempt after the first as a retry in stats.
func retryWrite(ctx context.Context, policy *models.RetryPolicy, stats *models.RestoreStats, write func() error) error {
	attempted := false

	return policy.Do(ctx, func() error {
		if attempted {
			stats.IncrRetryPolicyAttempts()
		}

		attempted = true

		return write()
	})
}

func shouldIgnore(err a.Error) bool {
	return err != nil && err.Matches(
		atypes.RECORD_TOO_BIG,
		atypes.KEY_MISMATCH,
		atypes.BIN_NAME_TOO_LONG,
		atypes.ALWAYS_FORBIDDEN,
		atypes.FAIL_FORBIDDEN,
		atypes.BIN_TYPE_ERROR,
		atypes.BIN_NOT_FOUND,
		atypes.KEY_NOT_FOUND_ERROR,
	)
}

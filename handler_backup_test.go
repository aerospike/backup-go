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
	"bytes"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	a "github.com/aerospike/aerospike-client-go/v8"
	"github.com/aerospike/backup-go/io/storage/options"
	"github.com/aerospike/backup-go/mocks"
	"github.com/aerospike/backup-go/models"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestBackupHandler_GoroutineLeak_OnSuccess(t *testing.T) {
	// Not running in parallel to measure goroutines globally
	testDir := t.TempDir()
	stateFile := filepath.Join(testDir, "state_file")

	// Setup mocks
	mockAerospikeClient := mocks.NewMockAerospikeClient(t)
	mockWriter := mocks.NewMockWriter(t)
	mockReader := mocks.NewMockStreamingReader(t)
	mockInfoGetter := mocks.NewMockClusterInfo(t)

	// Configure mock expectations
	mockWriter.EXPECT().GetType().Return("local").Maybe()
	mockWriter.EXPECT().GetOptions().Return(options.Options{
		IsDir: true,
	}).Maybe()
	mockWriter.EXPECT().Remove(mock.Anything, mock.Anything).Return(nil).Maybe()
	mockInfoGetter.EXPECT().GetSIndexInfo(mock.Anything, mock.Anything).Return(models.SIndexInfo{}, nil).Maybe()
	mockInfoGetter.EXPECT().SupportsVectorDataType(mock.Anything).Return(false, nil).Maybe()

	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))

	cfg := NewDefaultBackupConfig()
	cfg.Namespace = "test"
	cfg.StateFile = stateFile
	cfg.PageSize = 100000
	cfg.PartitionFilters = []*a.PartitionFilter{
		NewPartitionFilterByID(1),
	}
	cfg.NoRecords = true // Skip actual backup
	cfg.NoUDFs = true
	cfg.NoIndexes = true

	// Count goroutines after setup, before creating handler
	// This isolates the handler's goroutine impact
	runtime.GC()
	time.Sleep(50 * time.Millisecond)
	initialGoroutines := runtime.NumGoroutine()

	// Create backup handler (spawns State goroutines)
	handler, err := newBackupHandler(
		t.Context(),
		cfg,
		mockAerospikeClient,
		logger,
		mockWriter,
		mockReader,
		nil, // scanLimiter
		mockInfoGetter,
	)
	require.NoError(t, err)
	require.NotNil(t, handler)

	// Simulate successful backup completion
	handler.done <- struct{}{}

	// Call Wait which should clean up all handler goroutines when returns
	err = handler.Wait(t.Context())
	require.NoError(t, err)

	// Give goroutines time to exit
	time.Sleep(200 * time.Millisecond)
	runtime.GC()

	// Count goroutines after cleanup
	finalGoroutines := runtime.NumGoroutine()
	leaked := finalGoroutines - initialGoroutines

	// No goroutines should be leaked by the handler
	require.LessOrEqual(t, leaked, 0,
		"goroutine leak detected: started with %d, ended with %d (leaked %d).",
		initialGoroutines, finalGoroutines, leaked)
}

// syncBuffer is a concurrency safe io.Writer, so log records emitted by handler
// goroutines can be inspected without racing the test.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.String()
}

func TestBackupHandler_Wait_StateCleanupFailureKeepsSuccess(t *testing.T) {
	t.Parallel()

	testDir := t.TempDir()
	stateFile := filepath.Join(testDir, "state_file")

	// Setup mocks
	mockAerospikeClient := mocks.NewMockAerospikeClient(t)
	mockWriter := mocks.NewMockWriter(t)
	mockReader := mocks.NewMockStreamingReader(t)
	mockInfoGetter := mocks.NewMockClusterInfo(t)

	// Configure mock expectations
	mockWriter.EXPECT().GetType().Return("local").Maybe()
	mockWriter.EXPECT().GetOptions().Return(options.Options{
		IsDir: true,
	}).Maybe()
	// Removing the state file fails, which must not affect the backup result.
	mockWriter.EXPECT().Remove(mock.Anything, mock.Anything).
		Return(errors.New("permission denied")).Once()
	mockInfoGetter.EXPECT().GetSIndexInfo(mock.Anything, mock.Anything).Return(models.SIndexInfo{}, nil).Maybe()
	mockInfoGetter.EXPECT().SupportsVectorDataType(mock.Anything).Return(false, nil).Maybe()

	logs := &syncBuffer{}
	logger := slog.New(slog.NewTextHandler(logs, nil))

	cfg := NewDefaultBackupConfig()
	cfg.Namespace = "test"
	cfg.StateFile = stateFile
	cfg.PageSize = 100000
	cfg.PartitionFilters = []*a.PartitionFilter{
		NewPartitionFilterByID(1),
	}
	cfg.NoRecords = true // Skip actual backup
	cfg.NoUDFs = true
	cfg.NoIndexes = true

	handler, err := newBackupHandler(
		t.Context(),
		cfg,
		mockAerospikeClient,
		logger,
		mockWriter,
		mockReader,
		nil, // scanLimiter
		mockInfoGetter,
	)
	require.NoError(t, err)
	require.NotNil(t, handler)

	// Simulate successful backup completion.
	handler.done <- struct{}{}

	// The job succeeded, so a failing state file cleanup is only logged.
	require.NoError(t, handler.Wait(t.Context()))
	require.Contains(t, logs.String(), "failed to cleanup state")
}

// TestNewBackupHandler_VectorDataTypeCheckFails checks that a failed vector data
// type check stops the backup instead of writing files with a wrong ASB version.
func TestNewBackupHandler_VectorDataTypeCheckFails(t *testing.T) {
	t.Parallel()

	errVersion := errors.New("version request failed")

	mockAerospikeClient := mocks.NewMockAerospikeClient(t)
	mockInfoGetter := mocks.NewMockClusterInfo(t)
	mockInfoGetter.EXPECT().SupportsVectorDataType(mock.Anything).Return(false, errVersion).Once()

	cfg := NewDefaultBackupConfig()
	cfg.NoIndexes = true

	handler, err := newBackupHandler(
		t.Context(),
		cfg,
		mockAerospikeClient,
		slog.New(slog.DiscardHandler),
		nil, // writer
		nil, // reader
		nil, // scanLimiter
		mockInfoGetter,
	)
	require.ErrorIs(t, err, errVersion)
	require.Nil(t, handler)
}

// TestNewBackupHandler_RecordsVersion checks that the ASB version of records files is
// raised only for a cluster with vector support: older releases of the library can
// restore version 3.1, but not 3.4.
func TestNewBackupHandler_RecordsVersion(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		want           string
		supportsVector bool
	}{
		{name: "no vector support", supportsVector: false, want: "Version 3.1\n"},
		{name: "vector support", supportsVector: true, want: "Version 3.4\n"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mockInfoGetter := mocks.NewMockClusterInfo(t)
			mockInfoGetter.EXPECT().SupportsVectorDataType(mock.Anything).Return(tt.supportsVector, nil).Once()

			cfg := NewDefaultBackupConfig()
			cfg.NoIndexes = true

			handler, err := newBackupHandler(
				t.Context(),
				cfg,
				mocks.NewMockAerospikeClient(t),
				slog.New(slog.DiscardHandler),
				nil, // writer
				nil, // reader
				nil, // scanLimiter
				mockInfoGetter,
			)
			require.NoError(t, err)
			t.Cleanup(handler.cancel)

			header := string(handler.encoder.GetHeader(true))
			require.True(t, strings.HasPrefix(header, tt.want), "unexpected header %q", header)
		})
	}
}

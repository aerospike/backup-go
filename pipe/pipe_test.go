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

package pipe

import (
	"context"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/aerospike/backup-go/models"
	"github.com/aerospike/backup-go/pipe/mocks"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestPipe_RunBackupPipe(t *testing.T) {
	t.Parallel()

	readersMock := mocks.NewMockReader(t)
	var (
		mockCounter  int
		counterMutex sync.Mutex
	)
	readersMock.EXPECT().Read(mock.Anything).RunAndReturn(func(context.Context) (*models.Token, error) {
		counterMutex.Lock()
		currentCount := mockCounter
		if currentCount < testCount*testParallel {
			mockCounter++
			counterMutex.Unlock()
			time.Sleep(testDelay)
			return testToken(), nil
		}
		counterMutex.Unlock()

		return nil, io.EOF
	})

	readersMock.EXPECT().Close()

	newProcessorMock := func() Processor {
		m := mocks.NewMockProcessor(t)
		m.EXPECT().Process(testToken()).Return(testToken(), nil)

		return m
	}

	writersMocks := mocks.NewMockWriter(t)
	var (
		mockCounterWrite int
		writeMutex       sync.Mutex
	)

	writersMocks.EXPECT().Write(testToken()).RunAndReturn(func(*models.Token) (int, error) {
		writeMutex.Lock()
		mockCounterWrite++
		writeMutex.Unlock()
		return testSize, nil
	})

	writersMocks.EXPECT().Close().Return(nil)

	readerSlice := make([]Reader, testParallel)
	for i := range testParallel {
		readerSlice[i] = readersMock
	}

	p, err := NewPipe(
		newProcessorMock,
		readerSlice,
		[]Writer{writersMocks, writersMocks, writersMocks},
		nil,
		RoundRobin,
	)
	require.NoError(t, err)
	require.NotNil(t, p)

	err = p.Run(t.Context())
	require.NoError(t, err)
	require.Equal(t, testCount*testParallel, mockCounterWrite)

	in, out := p.GetMetrics()
	require.Equal(t, 0, in)
	require.Equal(t, 0, out)
}

func TestPipe_RunBackupPipeError(t *testing.T) {
	t.Parallel()

	readersMock := mocks.NewMockReader(t)
	var (
		mockCounter  int
		counterMutex sync.Mutex
	)
	readersMock.EXPECT().Read(mock.Anything).RunAndReturn(func(context.Context) (*models.Token, error) {
		counterMutex.Lock()
		currentCount := mockCounter
		if currentCount < testCount {
			mockCounter++
			counterMutex.Unlock()
			time.Sleep(testDelay)
			return testToken(), nil
		}
		counterMutex.Unlock()

		return nil, errTest
	})
	readersMock.EXPECT().Close()

	newProcessorMock := func() Processor {
		m := mocks.NewMockProcessor(t)
		m.EXPECT().Process(testToken()).Return(testToken(), nil)

		return m
	}

	writersMocks := mocks.NewMockWriter(t)
	var mockCounterWrite int
	var writeMutex sync.Mutex
	writersMocks.EXPECT().Write(testToken()).RunAndReturn(func(*models.Token) (int, error) {
		writeMutex.Lock()
		currentCount := mockCounterWrite
		if currentCount < testCount {
			mockCounterWrite++
			counterMutex.Lock()
			mockCounter++
			counterMutex.Unlock()
			writeMutex.Unlock()
			time.Sleep(testDelay)
			return testSize, nil
		}
		writeMutex.Unlock()

		return 0, errTest
	})
	writersMocks.EXPECT().Close().Return(nil)

	p, err := NewPipe(
		newProcessorMock,
		[]Reader{readersMock, readersMock, readersMock},
		[]Writer{writersMocks, writersMocks, writersMocks},
		nil,
		Fixed,
	)
	require.NoError(t, err)
	require.NotNil(t, p)

	err = p.Run(t.Context())
	require.ErrorIs(t, err, errTest)
}

func TestPipe_NewBackupPipeError(t *testing.T) {
	t.Parallel()

	newProcessorMock := func() Processor {
		m := mocks.NewMockProcessor(t)
		m.EXPECT().Process(testToken()).Return(testToken(), nil)

		return m
	}

	p, err := NewPipe(
		newProcessorMock,
		nil,
		nil,
		nil,
		Fixed,
	)
	require.ErrorContains(t, err, "failed to create fanout")
	require.Nil(t, p)
}

func TestPipe_FixedConnectsReaderToItsWriter(t *testing.T) {
	t.Parallel()

	const (
		lanes  = 4
		tokens = 3 * readerBufferSize
	)

	readers := make([]Reader, lanes)
	writers := make([]Writer, lanes)
	written := make([][]uint64, lanes)

	for i := range lanes {
		next := uint64(0)
		reader := mocks.NewMockReader(t)
		reader.EXPECT().Read(mock.Anything).RunAndReturn(func(context.Context) (*models.Token, error) {
			if next == tokens {
				return nil, io.EOF
			}
			next++

			return &models.Token{Type: models.TokenTypeRecord, Size: uint64(i)*tokens + next}, nil
		})
		reader.EXPECT().Close()

		writer := mocks.NewMockWriter(t)
		writer.EXPECT().Write(mock.Anything).RunAndReturn(func(token *models.Token) (int, error) {
			written[i] = append(written[i], token.Size)
			return 1, nil
		})
		writer.EXPECT().Close().Return(nil).Once()

		readers[i], writers[i] = reader, writer
	}

	newProcessor := func() Processor {
		m := mocks.NewMockProcessor(t)
		m.EXPECT().Process(mock.Anything).RunAndReturn(func(token *models.Token) (*models.Token, error) {
			return token, nil
		})

		return m
	}

	p, err := NewPipe(newProcessor, readers, writers, nil, Fixed)
	require.NoError(t, err)
	require.NoError(t, p.Run(t.Context()))

	for i := range lanes {
		require.Len(t, written[i], tokens)

		for j, size := range written[i] {
			require.Equal(t, uint64(i*tokens+j+1), size)
		}
	}
}

func TestPipe_FixedWriterErrorStopsReader(t *testing.T) {
	t.Parallel()

	// The reader never ends by itself, so only the failed writer can stop the pipe.
	reader := mocks.NewMockReader(t)
	reader.EXPECT().Read(mock.Anything).Return(testToken(), nil)
	reader.EXPECT().Close()

	writer := mocks.NewMockWriter(t)
	writer.EXPECT().Write(mock.Anything).Return(0, errTest)
	writer.EXPECT().Close().Return(nil)

	newProcessor := func() Processor {
		m := mocks.NewMockProcessor(t)
		m.EXPECT().Process(mock.Anything).Return(testToken(), nil)

		return m
	}

	p, err := NewPipe(newProcessor, []Reader{reader}, []Writer{writer}, nil, Fixed)
	require.NoError(t, err)
	require.ErrorIs(t, p.Run(t.Context()), errTest)
}

func TestPipe_FixedMetricsCountQueue(t *testing.T) {
	t.Parallel()

	p, err := NewPipe(func() Processor { return nil }, []Reader{nil}, []Writer{nil}, nil, Fixed)
	require.NoError(t, err)

	p.queues[0] <- testToken()

	in, out := p.GetMetrics()
	require.Equal(t, 1, in)
	require.Equal(t, 0, out)

	p.Close()

	in, out = p.GetMetrics()
	require.Zero(t, in+out)
}

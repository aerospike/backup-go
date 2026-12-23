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
	"testing/synctest"
	"time"

	"github.com/aerospike/backup-go/models"
	"github.com/aerospike/backup-go/pipe/mocks"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

const testParallel = 10

func TestPools_RunReaderBackupPool(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		readMock := mocks.NewMockReader(t)
		var (
			mockCounter  int
			counterMutex sync.Mutex
		)

		readMock.EXPECT().Read(mock.Anything).RunAndReturn(func(context.Context) (*models.Token, error) {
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

		readMock.EXPECT().Close()

		newProcessorMock := func() Processor {
			m := mocks.NewMockProcessor(t)
			m.EXPECT().Process(testToken()).Return(testToken(), nil)

			return m
		}

		pool := NewReaderPool([]Reader{readMock, readMock, readMock}, newProcessorMock)
		require.NotNil(t, pool)

		err := pool.Run(t.Context())
		require.NoError(t, err)

		var resultCounter int
		for i := range pool.Outputs {
			for range pool.Outputs[i] {
				resultCounter++
			}
		}

		require.Equal(t, testCount*testParallel, resultCounter)
	})
}

func TestPools_RunReaderBackupPoolError(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		readMock := mocks.NewMockReader(t)
		var (
			mockCounter  int
			counterMutex sync.Mutex
		)

		readMock.EXPECT().Read(mock.Anything).RunAndReturn(func(context.Context) (*models.Token, error) {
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

		readMock.EXPECT().Close()

		newProcessorMock := func() Processor {
			m := mocks.NewMockProcessor(t)
			m.EXPECT().Process(testToken()).Return(testToken(), nil)

			return m
		}

		pool := NewReaderPool([]Reader{readMock, readMock, readMock}, newProcessorMock)
		require.NotNil(t, pool)

		err := pool.Run(t.Context())
		require.ErrorIs(t, err, errTest)
	})
}

func TestPools_RunNewWriterBackupPool(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		writeMock := mocks.NewMockWriter(t)
		var (
			mockCounterWrite int
			writeMutex       sync.Mutex
		)

		writeMock.EXPECT().Write(testToken()).RunAndReturn(func(*models.Token) (int, error) {
			writeMutex.Lock()
			mockCounterWrite++
			writeMutex.Unlock()
			return testSize, nil
		})

		writeMock.EXPECT().Close().Return(nil)

		writers := make([]Writer, testParallel)
		for i := range testParallel {
			writers[i] = writeMock
		}

		pool := NewWriterPool(writers, nil)
		require.NotNil(t, pool)

		go func() {
			for range testCount {
				for i := range pool.Inputs {
					time.Sleep(testDelay)
					pool.Inputs[i] <- testToken()
				}
			}

			for i := range pool.Inputs {
				close(pool.Inputs[i])
			}
		}()

		err := pool.Run(t.Context())
		require.NoError(t, err)

		require.Equal(t, testCount*testParallel, mockCounterWrite)
	})
}

func TestPools_RunNewWriterBackupPoolError(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		writeMock := mocks.NewMockWriter(t)
		var (
			mockCounter  int
			counterMutex sync.Mutex
		)

		writeMock.EXPECT().Write(testToken()).RunAndReturn(func(*models.Token) (int, error) {
			counterMutex.Lock()
			currentCount := mockCounter
			if currentCount < testCount {
				mockCounter++
				counterMutex.Unlock()
				time.Sleep(testDelay)
				return testSize, nil
			}
			counterMutex.Unlock()

			return 0, errTest
		})

		writeMock.EXPECT().Close().Return(nil)

		pool := NewWriterPool([]Writer{writeMock, writeMock, writeMock}, nil)
		require.NotNil(t, pool)

		var producer sync.WaitGroup
		// The producer outlives the failed pool and must exit before the bubble ends.
		defer producer.Wait()

		producer.Go(func() {
			for range testCount * 2 {
				for i := range pool.Inputs {
					time.Sleep(testDelay)
					pool.Inputs[i] <- testToken()
				}
			}

			for i := range pool.Inputs {
				close(pool.Inputs[i])
			}
		})

		err := pool.Run(t.Context())
		require.ErrorIs(t, err, errTest)
	})
}

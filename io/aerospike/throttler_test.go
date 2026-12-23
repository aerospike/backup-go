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
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func TestThrottleLimiter_NotifyUnblocksWait(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		tl := NewThrottleLimiter(2, 10*time.Second)
		ctx := t.Context()
		start := time.Now()

		var wokenUp atomic.Int32
		go func() {
			tl.Wait(ctx)
			wokenUp.Add(1)
		}()

		synctest.Wait()
		require.Zero(t, wokenUp.Load(), "Wait should have blocked")

		tl.Notify(ctx)

		synctest.Wait()
		require.Equal(t, int32(1), wokenUp.Load(), "Wait should have been unblocked by Notify")
		require.Zero(t, time.Since(start), "Wait should not have waited for the timeout")
	})
}

func TestThrottleLimiter_OneNotifyPerWait(t *testing.T) {
	t.Parallel()

	const waiters = 3

	synctest.Test(t, func(t *testing.T) {
		tl := NewThrottleLimiter(5, 10*time.Second)
		ctx := t.Context()
		start := time.Now()

		var wokenCount atomic.Int32
		for range waiters {
			go func() {
				tl.Wait(ctx)
				wokenCount.Add(1)
			}()
		}

		synctest.Wait()
		require.Zero(t, wokenCount.Load(), "Wait should have blocked")

		for i := range waiters {
			tl.Notify(ctx)

			synctest.Wait()
			require.Equal(t, int32(i+1), wokenCount.Load(), "each Notify should wake one waiter")
		}

		require.Zero(t, time.Since(start), "Wait should not have waited for the timeout")
	})
}

func TestThrottleLimiter_TimeoutFallback(t *testing.T) {
	t.Parallel()

	const (
		timeout = 100 * time.Millisecond
		// Bounds of the random jitter that Wait adds to the timeout.
		minJitter = 1 * time.Second
		maxJitter = 2 * time.Second
	)

	synctest.Test(t, func(t *testing.T) {
		tl := NewThrottleLimiter(2, timeout)
		start := time.Now()

		tl.Wait(t.Context())

		elapsed := time.Since(start)
		require.GreaterOrEqual(t, elapsed, timeout+minJitter)
		require.LessOrEqual(t, elapsed, timeout+maxJitter)
	})
}

func TestThrottleLimiter_ContextCancel(t *testing.T) {
	t.Parallel()

	const cancelAfter = 100 * time.Millisecond

	synctest.Test(t, func(t *testing.T) {
		tl := NewThrottleLimiter(2, 10*time.Second)

		ctx, cancel := context.WithTimeout(t.Context(), cancelAfter)
		defer cancel()

		start := time.Now()

		tl.Wait(ctx)

		require.Equal(t, cancelAfter, time.Since(start), "Wait should return as soon as the context is done")
	})
}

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

package models

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v3"
)

const (
	testBaseTimeout = 100 * time.Millisecond
	testMultiplier  = 2.0
	testMaxRetries  = 3
)

func TestNewRetryPolicy(t *testing.T) {
	t.Parallel()

	t.Run("Creates policy with given values", func(t *testing.T) {
		t.Parallel()

		policy := NewRetryPolicy(testBaseTimeout, testMultiplier, testMaxRetries, nil)

		require.NotNil(t, policy)
		require.Equal(t, testBaseTimeout, policy.BaseTimeout)
		require.InDelta(t, testMultiplier, policy.Multiplier, 1e-6)
		require.Equal(t, uint(testMaxRetries), policy.MaxRetries)
	})

	t.Run("Creates policy with zero values", func(t *testing.T) {
		t.Parallel()

		policy := NewRetryPolicy(0, 1.0, 0, nil)

		require.NotNil(t, policy)
		require.Equal(t, time.Duration(0), policy.BaseTimeout)
		require.InDelta(t, 1.0, policy.Multiplier, 1e-6)
		require.Equal(t, uint(0), policy.MaxRetries)
	})

	t.Run("Creates policy with large values", func(t *testing.T) {
		t.Parallel()

		largeTimeout := 1 * time.Hour
		largeMultiplier := 10.0
		largeMaxRetries := uint(1000)

		policy := NewRetryPolicy(largeTimeout, largeMultiplier, largeMaxRetries, nil)

		require.NotNil(t, policy)
		require.Equal(t, largeTimeout, policy.BaseTimeout)
		require.InDelta(t, largeMultiplier, policy.Multiplier, 1e-6)
		require.Equal(t, largeMaxRetries, policy.MaxRetries)
	})

	t.Run("Creates policy with fractional multiplier", func(t *testing.T) {
		t.Parallel()

		policy := NewRetryPolicy(testBaseTimeout, 1.5, testMaxRetries, nil)

		require.NotNil(t, policy)
		require.InDelta(t, 1.5, policy.Multiplier, 1e-6)
	})

	t.Run("Stores shouldRetry", func(t *testing.T) {
		t.Parallel()

		policy := NewRetryPolicy(testBaseTimeout, testMultiplier, testMaxRetries, onlyTransient)

		require.NotNil(t, policy)
		require.NotNil(t, policy.ShouldRetry)
		assert.True(t, policy.ShouldRetry(errTestTransient))
		assert.False(t, policy.ShouldRetry(errTestPermanent))
	})

	t.Run("Keeps nil shouldRetry", func(t *testing.T) {
		t.Parallel()

		policy := NewRetryPolicy(testBaseTimeout, testMultiplier, testMaxRetries, nil)

		require.NotNil(t, policy)
		assert.Nil(t, policy.ShouldRetry)
	})
}

func TestNewDefaultRetryPolicy(t *testing.T) {
	t.Parallel()

	t.Run("Creates policy with default values", func(t *testing.T) {
		t.Parallel()

		policy := NewDefaultRetryPolicy()

		require.NotNil(t, policy)
		require.Equal(t, 1000*time.Millisecond, policy.BaseTimeout)
		require.InDelta(t, 2.0, policy.Multiplier, 1e-6)
		require.Equal(t, uint(3), policy.MaxRetries)
	})
}

func TestRetryPolicy_Validate(t *testing.T) {
	t.Parallel()

	t.Run("Valid policy passes validation", func(t *testing.T) {
		t.Parallel()

		policy := NewRetryPolicy(testBaseTimeout, testMultiplier, testMaxRetries, nil)

		err := policy.Validate()

		require.NoError(t, err)
	})

	t.Run("Nil policy passes validation", func(t *testing.T) {
		t.Parallel()

		var policy *RetryPolicy

		err := policy.Validate()

		require.NoError(t, err)
	})

	t.Run("Zero max retries passes validation", func(t *testing.T) {
		t.Parallel()

		policy := NewRetryPolicy(testBaseTimeout, testMultiplier, 0, nil)

		err := policy.Validate()

		require.NoError(t, err)
	})

	t.Run("Negative base timeout fails validation", func(t *testing.T) {
		t.Parallel()

		policy := NewRetryPolicy(-1*time.Second, testMultiplier, testMaxRetries, nil)

		err := policy.Validate()

		require.Error(t, err)
		require.Contains(t, err.Error(), "base timeout must be non-negative")
	})

	t.Run("Zero multiplier fails validation", func(t *testing.T) {
		t.Parallel()

		policy := NewRetryPolicy(testBaseTimeout, 0, testMaxRetries, nil)

		err := policy.Validate()

		require.Error(t, err)
		require.Contains(t, err.Error(), "multiplier must be greater than or equal to 1")
	})

	t.Run("Negative multiplier fails validation", func(t *testing.T) {
		t.Parallel()

		policy := NewRetryPolicy(testBaseTimeout, -1.5, testMaxRetries, nil)

		err := policy.Validate()

		require.Error(t, err)
		require.Contains(t, err.Error(), "multiplier must be greater than or equal to 1")
	})

	t.Run("Multiplier less than 1 fails validation", func(t *testing.T) {
		t.Parallel()

		policy := NewRetryPolicy(testBaseTimeout, 0.5, testMaxRetries, nil)

		err := policy.Validate()

		require.Error(t, err)
		require.Contains(t, err.Error(), "multiplier must be greater than or equal to 1")
	})

	t.Run("Valid policy with minimum values", func(t *testing.T) {
		t.Parallel()

		policy := NewRetryPolicy(0, 1.0, 0, nil)

		err := policy.Validate()

		require.NoError(t, err)
	})

	t.Run("Valid policy with large max retries", func(t *testing.T) {
		t.Parallel()

		policy := NewRetryPolicy(testBaseTimeout, testMultiplier, 10000, nil)

		err := policy.Validate()

		require.NoError(t, err)
	})
}

func TestRetryPolicy_Do(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		policy         *RetryPolicy
		operation      func() (callCount *int, operation func() error)
		contextTimeout time.Duration
		wantErr        bool
		wantCallCount  int
	}{
		{
			name:   "success on first attempt",
			policy: NewRetryPolicy(10*time.Millisecond, 2.0, 3, nil),
			operation: func() (callCount *int, operation func() error) {
				count := 0
				return &count, func() error {
					count++
					return nil
				}
			},
			wantErr:       false,
			wantCallCount: 1,
		},
		{
			name:   "success on second attempt",
			policy: NewRetryPolicy(10*time.Millisecond, 2.0, 3, nil),
			operation: func() (callCount *int, operation func() error) {
				count := 0
				return &count, func() error {
					count++
					if count < 2 {
						return errors.New("temporary error")
					}
					return nil
				}
			},
			wantErr:       false,
			wantCallCount: 2,
		},
		{
			name:   "success on third attempt",
			policy: NewRetryPolicy(10*time.Millisecond, 2.0, 3, nil),
			operation: func() (callCount *int, operation func() error) {
				count := 0
				return &count, func() error {
					count++
					if count < 3 {
						return errors.New("temporary error")
					}
					return nil
				}
			},
			wantErr:       false,
			wantCallCount: 3,
		},
		{
			name:   "all attempts fail",
			policy: NewRetryPolicy(10*time.Millisecond, 2.0, 2, nil),
			operation: func() (callCount *int, operation func() error) {
				count := 0
				return &count, func() error {
					count++
					return errors.New("persistent error")
				}
			},
			wantErr:       true,
			wantCallCount: 3,
		},
		{
			name:   "no retries (MaxRetries=0)",
			policy: NewRetryPolicy(10*time.Millisecond, 2.0, 0, nil),
			operation: func() (callCount *int, operation func() error) {
				count := 0
				return &count, func() error {
					count++
					return errors.New("error on first attempt")
				}
			},
			wantErr:       true,
			wantCallCount: 1,
		},
		{
			name:   "context canceled during retry",
			policy: NewRetryPolicy(100*time.Millisecond, 2.0, 5, nil),
			operation: func() (callCount *int, operation func() error) {
				count := 0
				return &count, func() error {
					count++
					return errors.New("error that triggers retry")
				}
			},
			// Cancel during sleep
			contextTimeout: 150 * time.Millisecond,
			wantErr:        true,
			wantCallCount:  2,
		},
		{
			name:   "nil policy executes once",
			policy: nil,
			operation: func() (callCount *int, operation func() error) {
				count := 0
				return &count, func() error {
					count++
					return nil
				}
			},
			wantErr:       false,
			wantCallCount: 1,
		},
		{
			name:   "nil policy with error executes once",
			policy: nil,
			operation: func() (callCount *int, operation func() error) {
				count := 0
				return &count, func() error {
					count++
					return errors.New("error")
				}
			},
			wantErr:       true,
			wantCallCount: 1,
		},
		{
			name:   "success with MaxRetries=1",
			policy: NewRetryPolicy(10*time.Millisecond, 2.0, 1, nil),
			operation: func() (callCount *int, operation func() error) {
				count := 0
				return &count, func() error {
					count++
					return nil
				}
			},
			wantErr:       false,
			wantCallCount: 1,
		},
		{
			name:   "all attempts fail with MaxRetries=1",
			policy: NewRetryPolicy(10*time.Millisecond, 2.0, 1, nil),
			operation: func() (callCount *int, operation func() error) {
				count := 0
				return &count, func() error {
					count++
					return errors.New("persistent error")
				}
			},
			wantErr:       true,
			wantCallCount: 2,
		},
		{
			// A zero base timeout is valid and means immediate retries. It must
			// still go through the backoff sleep without panicking.
			name:   "zero base timeout retries immediately",
			policy: NewRetryPolicy(0, 1.0, testMaxRetries, nil),
			operation: func() (callCount *int, operation func() error) {
				count := 0
				return &count, func() error {
					count++
					return errors.New("persistent error")
				}
			},
			wantErr:       true,
			wantCallCount: testMaxRetries + 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			if tt.contextTimeout > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, tt.contextTimeout)
				defer cancel()
			}

			callCount, operation := tt.operation()

			err := tt.policy.Do(ctx, operation)

			if (err != nil) != tt.wantErr {
				t.Errorf("Do() error = %v, wantErr %v", err, tt.wantErr)
			}

			if *callCount != tt.wantCallCount {
				t.Errorf("Do() callCount = %v, want %v", *callCount, tt.wantCallCount)
			}
		})
	}
}

// TestRetryPolicy_Do_CanceledContext checks that the operation is not executed
// when the context is canceled before the first attempt.
func TestRetryPolicy_Do_CanceledContext(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		policy *RetryPolicy
	}{
		{name: "with retries", policy: NewRetryPolicy(10*time.Millisecond, 2.0, 3, nil)},
		{name: "no retries", policy: NewRetryPolicy(10*time.Millisecond, 2.0, 0, nil)},
		{name: "nil policy", policy: nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithCancel(t.Context())
			cancel()

			called := false
			err := tt.policy.Do(ctx, func() error {
				called = true
				return nil
			})

			require.ErrorIs(t, err, context.Canceled)
			require.False(t, called)
		})
	}
}

// TestRetryPolicy_Do_CanceledBetweenImmediateRetries checks that a context canceled
// by an attempt stops the retries even when they have no backoff to wait for.
func TestRetryPolicy_Do_CanceledBetweenImmediateRetries(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(t.Context())

	calls := 0
	err := NewRetryPolicy(0, 1.0, 5, nil).Do(ctx, func() error {
		calls++

		cancel()

		return errors.New("temporary error")
	})

	require.ErrorIs(t, err, context.Canceled)
	require.ErrorContains(t, err, "temporary error")
	require.Equal(t, 1, calls)
}

func TestRetryPolicy_calculateDelay(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		baseTimeout time.Duration
		multiplier  float64
		attempt     uint
		wantMin     time.Duration
		wantMax     time.Duration
	}{
		{
			name:        "zero base timeout yields no delay and no jitter",
			baseTimeout: 0,
			multiplier:  testMultiplier,
			attempt:     0,
			wantMin:     0,
			wantMax:     0,
		},
		{
			name:        "zero base timeout on a later attempt",
			baseTimeout: 0,
			multiplier:  testMultiplier,
			attempt:     testMaxRetries,
			wantMin:     0,
			wantMax:     0,
		},
		{
			// 10% of 5ns truncates to 0, so there is no jitter to apply.
			name:        "base delay too small to carry jitter",
			baseTimeout: 5 * time.Nanosecond,
			multiplier:  1.0,
			attempt:     0,
			wantMin:     5 * time.Nanosecond,
			wantMax:     5 * time.Nanosecond,
		},
		{
			name:        "first attempt stays within the jitter band",
			baseTimeout: testBaseTimeout,
			multiplier:  testMultiplier,
			attempt:     0,
			wantMin:     90 * time.Millisecond,
			wantMax:     110 * time.Millisecond,
		},
		{
			name:        "delay grows with the multiplier",
			baseTimeout: testBaseTimeout,
			multiplier:  testMultiplier,
			attempt:     2,
			wantMin:     360 * time.Millisecond,
			wantMax:     440 * time.Millisecond,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			policy := NewRetryPolicy(tt.baseTimeout, tt.multiplier, testMaxRetries, nil)

			var delay time.Duration

			require.NotPanics(t, func() {
				delay = policy.calculateDelay(tt.attempt)
			})

			require.GreaterOrEqual(t, delay, tt.wantMin)
			require.LessOrEqual(t, delay, tt.wantMax)
		})
	}
}

func TestRetryPolicy_Do_ErrorMessages(t *testing.T) {
	t.Parallel()

	t.Run("error message contains attempt count", func(t *testing.T) {
		t.Parallel()

		policy := NewRetryPolicy(10*time.Millisecond, 2.0, 2, nil)
		ctx := t.Context()

		err := policy.Do(ctx, func() error {
			return errors.New("test error")
		})

		require.Error(t, err)
		require.Contains(t, err.Error(), "failed after 3 attempt(s)")
		require.Contains(t, err.Error(), "test error")
	})

	t.Run("context error is joined with last operation error", func(t *testing.T) {
		t.Parallel()

		policy := NewRetryPolicy(100*time.Millisecond, 2.0, 5, nil)
		ctx, cancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
		defer cancel()

		err := policy.Do(ctx, func() error {
			return errors.New("operation error")
		})

		require.Error(t, err)
		// Should contain both context error and operation error
		require.Contains(t, err.Error(), "context deadline exceeded")
		require.Contains(t, err.Error(), "operation error")
	})
}

func TestRetryPolicy_Do_ThreadSafety(t *testing.T) {
	t.Parallel()

	policy := NewRetryPolicy(10*time.Millisecond, 2.0, 3, nil)
	const numGoroutines = 100
	errChan := make(chan error, numGoroutines)

	for range numGoroutines {
		go func() {
			ctx := t.Context()
			callCount := 0

			err := policy.Do(ctx, func() error {
				callCount++
				if callCount < 2 {
					return errors.New("temporary error")
				}
				return nil
			})

			errChan <- err
		}()
	}

	// Collect results
	for range numGoroutines {
		err := <-errChan
		require.NoError(t, err)
	}
}

// failedAfterFmt is the prefix of the error of a Do that ran out of attempts
// or stopped early, by the number of attempts made.
const failedAfterFmt = "failed after %d attempt(s)"

var (
	errTestTransient = errors.New("transient error")
	errTestPermanent = errors.New("permanent error")
)

// alwaysRetry is a ShouldRetry predicate that accepts every error.
func alwaysRetry(error) bool {
	return true
}

// onlyTransient is a ShouldRetry predicate that accepts errTestTransient only.
func onlyTransient(err error) bool {
	return errors.Is(err, errTestTransient)
}

func TestRetryPolicy_Do_ShouldRetry(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		giveMaxRetries uint
		// giveErrs are the results of the attempts in order; the last one
		// repeats for every further attempt.
		giveErrs         []error
		wantCalls        int
		wantChecks       int
		wantErr          error
		wantNotRetryable bool
	}{
		{
			name:             "non-retryable error stops at once",
			giveMaxRetries:   testMaxRetries,
			giveErrs:         []error{errTestPermanent},
			wantCalls:        1,
			wantChecks:       1,
			wantErr:          errTestPermanent,
			wantNotRetryable: true,
		},
		{
			name:             "retryable then non-retryable error",
			giveMaxRetries:   testMaxRetries,
			giveErrs:         []error{errTestTransient, errTestPermanent},
			wantCalls:        2,
			wantChecks:       2,
			wantErr:          errTestPermanent,
			wantNotRetryable: true,
		},
		{
			name:           "retryable errors use up the attempts",
			giveMaxRetries: testMaxRetries,
			giveErrs:       []error{errTestTransient},
			wantCalls:      testMaxRetries + 1,
			wantChecks:     testMaxRetries,
			wantErr:        errTestTransient,
		},
		{
			name:           "non-retryable error on the last attempt",
			giveMaxRetries: testMaxRetries,
			giveErrs: []error{
				errTestTransient, errTestTransient, errTestTransient, errTestPermanent,
			},
			wantCalls:  testMaxRetries + 1,
			wantChecks: testMaxRetries,
			wantErr:    errTestPermanent,
		},
		{
			name:           "no retries",
			giveMaxRetries: 0,
			giveErrs:       []error{errTestPermanent},
			wantCalls:      1,
			wantChecks:     0,
			wantErr:        errTestPermanent,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var (
				calls, checks int
				lastErr       error
			)

			policy := NewRetryPolicy(0, testMultiplier, tt.giveMaxRetries, func(err error) bool {
				checks++

				// The predicate gets the error of the attempt as it is.
				assert.Same(t, lastErr, err)

				return onlyTransient(err)
			})

			err := policy.Do(t.Context(), func() error {
				lastErr = tt.giveErrs[min(calls, len(tt.giveErrs)-1)]
				calls++

				return lastErr
			})

			assert.Equal(t, tt.wantCalls, calls)
			assert.Equal(t, tt.wantChecks, checks)
			require.ErrorIs(t, err, tt.wantErr)
			assert.Equal(t, tt.wantNotRetryable, errors.Is(err, ErrNotRetryable))
			assert.ErrorContains(t, err, fmt.Sprintf(failedAfterFmt, tt.wantCalls))
		})
	}
}

// TestRetryPolicy_Do_ShouldRetrySuccess checks that an accepted error is
// retried until an attempt succeeds.
func TestRetryPolicy_Do_ShouldRetrySuccess(t *testing.T) {
	t.Parallel()

	var calls, checks int

	policy := NewRetryPolicy(0, testMultiplier, testMaxRetries, func(err error) bool {
		checks++

		return onlyTransient(err)
	})

	err := policy.Do(t.Context(), func() error {
		calls++
		if calls == 1 {
			return errTestTransient
		}

		return nil
	})

	require.NoError(t, err)
	assert.Equal(t, 2, calls)
	assert.Equal(t, 1, checks)
}

// TestRetryPolicy_Do_ShouldRetryCanceled checks that a context canceled by an
// attempt ends Do the same way whatever the predicate says, without asking it.
func TestRetryPolicy_Do_ShouldRetryCanceled(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name            string
		giveShouldRetry bool
	}{
		{name: "predicate accepts", giveShouldRetry: true},
		{name: "predicate rejects", giveShouldRetry: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithCancel(t.Context())

			var calls, checks int

			policy := NewRetryPolicy(0, testMultiplier, testMaxRetries, func(error) bool {
				checks++

				return tt.giveShouldRetry
			})

			err := policy.Do(ctx, func() error {
				calls++

				cancel()

				return errTestTransient
			})

			require.ErrorIs(t, err, context.Canceled)
			require.ErrorIs(t, err, errTestTransient)
			require.NotErrorIs(t, err, ErrNotRetryable)
			assert.Equal(t, 1, calls)
			assert.Equal(t, 0, checks)
		})
	}
}

func TestRetryPolicy_shouldRetry(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		policy *RetryPolicy
		want   bool
	}{
		{name: "nil policy", policy: nil, want: true},
		{name: "nil predicate", policy: &RetryPolicy{}, want: true},
		{name: "predicate accepts", policy: &RetryPolicy{ShouldRetry: alwaysRetry}, want: true},
		{name: "predicate rejects", policy: &RetryPolicy{ShouldRetry: onlyTransient}, want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.policy.shouldRetry(errTestPermanent))
		})
	}
}

// TestRetryPolicy_JSON checks that a policy, alone, by value or inside another
// struct, encodes to JSON with or without a predicate, which is skipped.
func TestRetryPolicy_JSON(t *testing.T) {
	t.Parallel()

	want := fmt.Sprintf(`{"BaseTimeout":%d,"Multiplier":%v,"MaxRetries":%d}`,
		testBaseTimeout.Nanoseconds(), testMultiplier, testMaxRetries)

	policy := NewRetryPolicy(testBaseTimeout, testMultiplier, testMaxRetries, nil)
	withPredicate := NewRetryPolicy(testBaseTimeout, testMultiplier, testMaxRetries, onlyTransient)

	tests := []struct {
		name string
		give any
		want string
	}{
		{name: "pointer without predicate", give: policy, want: want},
		{name: "pointer with predicate", give: withPredicate, want: want},
		{name: "value with predicate", give: *withPredicate, want: want},
		{
			name: "inside a struct",
			give: struct{ Policy *RetryPolicy }{Policy: withPredicate},
			want: `{"Policy":` + want + `}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := json.Marshal(tt.give)
			require.NoError(t, err)
			assert.JSONEq(t, tt.want, string(got))
		})
	}
}

// TestRetryPolicy_YAML checks that a policy encodes to YAML with or without a
// predicate, which is skipped.
func TestRetryPolicy_YAML(t *testing.T) {
	t.Parallel()

	policy := NewRetryPolicy(testBaseTimeout, testMultiplier, testMaxRetries, nil)
	withPredicate := NewRetryPolicy(testBaseTimeout, testMultiplier, testMaxRetries, onlyTransient)

	want, err := yaml.Marshal(policy)
	require.NoError(t, err)

	got, err := yaml.Marshal(withPredicate)
	require.NoError(t, err)
	assert.Equal(t, string(want), string(got))
}

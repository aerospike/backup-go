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
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"time"

	"github.com/aerospike/backup-go/errclass"
)

// jitterPercent is the fraction of the calculated delay used as +-jitter.
const jitterPercent = 0.1

// ErrNotRetryable is wrapped by the error of [RetryPolicy.Do] when it stopped
// before using up its attempts because [RetryPolicy.ShouldRetry] rejected the
// error of an attempt. That error stays in the chain too.
var ErrNotRetryable = errors.New("error is not retryable")

// RetryPolicy defines the configuration for retry attempts in case of failures.
type RetryPolicy struct {
	// BaseTimeout is the initial delay between retry attempts.
	BaseTimeout time.Duration

	// Multiplier is used to increase the delay between subsequent retry attempts.
	// The delay before retry n, counted from 1, is BaseTimeout * Multiplier^(n-1),
	// with +-10% jitter.
	Multiplier float64

	// MaxRetries is the maximum number of retry attempts that will be made after
	// the first attempt, so the operation runs at most MaxRetries+1 times.
	// If set to 0, no retries will be performed.
	MaxRetries uint

	// ShouldRetry reports whether a failed attempt is worth another try. It is
	// called with the error of each failed attempt that has retries left, unless
	// ctx is already done; if it returns false, Do stops at once and returns an
	// error that wraps both that error and [ErrNotRetryable]. It may be called
	// from several goroutines at once, so it must be safe for concurrent use.
	// If nil, every error is retried.
	//
	// The predicate applies in every component the policy is passed to, and
	// each of them hands it errors of its own shape. Give each component its own
	// RetryPolicy value when they need different predicates. A component may
	// count or prepare a retry, such as reopening a stream, before the
	// predicate rejects it.
	//
	// Because of this field, RetryPolicy values cannot be compared with == or
	// used as map keys, and reflect.DeepEqual reports two policies with a
	// non-nil ShouldRetry as different. The field is skipped by JSON and YAML
	// encoding.
	ShouldRetry func(err error) bool `json:"-" yaml:"-"`
}

// NewRetryPolicy returns new configuration for retry attempts in case of failures.
func NewRetryPolicy(baseTimeout time.Duration, multiplier float64, maxRetries uint) *RetryPolicy {
	return &RetryPolicy{
		BaseTimeout: baseTimeout,
		Multiplier:  multiplier,
		MaxRetries:  maxRetries,
	}
}

// NewDefaultRetryPolicy returns a new RetryPolicy with default values.
func NewDefaultRetryPolicy() *RetryPolicy {
	return NewRetryPolicy(1000*time.Millisecond, 2.0, 3)
}

// Validate checks retry policy values.
func (p *RetryPolicy) Validate() error {
	if p == nil {
		return nil
	}

	if p.BaseTimeout < 0 {
		return fmt.Errorf("%w: base timeout must be non-negative", errclass.ErrInvalidConfig)
	}

	if p.Multiplier < 1 {
		return fmt.Errorf("%w: multiplier must be greater than or equal to 1", errclass.ErrInvalidConfig)
	}

	return nil
}

// totalAttempts returns the total number of attempts: the first one plus the
// retries. A nil policy makes a single attempt.
func (p *RetryPolicy) totalAttempts() uint {
	if p == nil {
		return 1
	}

	return p.MaxRetries + 1
}

// shouldRetry reports whether err is worth another attempt. Without a
// ShouldRetry predicate every error is.
func (p *RetryPolicy) shouldRetry(err error) bool {
	if p == nil || p.ShouldRetry == nil {
		return true
	}

	return p.ShouldRetry(err)
}

// wait blocks for the backoff that precedes the attempt: nothing before the
// first one. Returns ctx.Err() if context is canceled before or during the wait.
func (p *RetryPolicy) wait(ctx context.Context, attempt uint) error {
	// Checked apart from the select below: with a zero delay both of its cases
	// are ready, and select would pick one of them at random.
	if err := ctx.Err(); err != nil {
		return err
	}

	if attempt == 0 {
		return nil
	}

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(p.calculateDelay(attempt - 1)):
		return nil
	}
}

// calculateDelay computes the delay with added jitter to prevent thundering herd.
// Jitter is +-10% of the calculated delay.
func (p *RetryPolicy) calculateDelay(attempt uint) time.Duration {
	baseDelay := time.Duration(float64(p.BaseTimeout) * math.Pow(p.Multiplier, float64(attempt)))

	jitter := retryJitter(baseDelay)
	delay := max(baseDelay+jitter, 0)

	return delay
}

// retryJitter computes the jitter of a retry delay to prevent thundering herd.
// It is a function, as it depends on the delay only, and is named after the
// retry policy, its only user, to keep it apart in the models package.
func retryJitter(baseDelay time.Duration) time.Duration {
	jitterAmount := time.Duration(float64(baseDelay) * jitterPercent)

	// A base delay of zero means the caller asked for immediate retries, so there
	// is nothing to spread out. Jitter is skipped here also because rand.Int64N
	// panics on a non-positive bound.
	if jitterAmount <= 0 {
		return 0
	}

	//nolint:gosec // rand is used for jitter, not critical for security.
	jitter := time.Duration(rand.Int64N(int64(jitterAmount*2))) - jitterAmount

	return jitter
}

// Do executes the operation with automatic retry logic.
// The operation is retried up to MaxRetries times with exponential backoff and jitter.
// Once all attempts are used up, it returns an error that wraps the error of
// the last one. If ShouldRetry rejects the error of an attempt that has retries
// left, it returns at once with an error that also wraps [ErrNotRetryable].
// The operation is not executed if ctx is already canceled.
func (p *RetryPolicy) Do(ctx context.Context, operation func() error) error {
	var lastErr error

	totalAttempts := p.totalAttempts()

	for attempt := range totalAttempts {
		// The operation may ignore ctx, so every attempt waits on it first.
		if err := p.wait(ctx, attempt); err != nil {
			// Show all errors if any.
			return errors.Join(err, lastErr)
		}

		lastErr = operation()
		if lastErr == nil {
			return nil
		}

		// A done ctx is left to the next wait, so that a canceled Do fails the
		// same way whatever the predicate says.
		if attempt+1 < totalAttempts && ctx.Err() == nil && !p.shouldRetry(lastErr) {
			return fmt.Errorf("failed after %d attempt(s): %w: %w", attempt+1, ErrNotRetryable, lastErr)
		}
	}

	return fmt.Errorf("failed after %d attempt(s): %w", totalAttempts, lastErr)
}

// Package tokenbucket implements the token bucket rate limiting algorithm.
//
// # How it works
//
// A bucket holds up to Capacity tokens. Tokens are added at a steady rate of
// RefillRate tokens every RefillInterval. When a request arrives, it consumes
// one (or N) tokens. If the bucket has enough tokens, the request is allowed
// and the tokens are deducted. If not, the request is denied.
//
// The bucket is "lazy": tokens are not added in a background goroutine. Instead,
// the number of tokens that would have accumulated since the last request is
// calculated on each call, which is more efficient and avoids goroutine leaks.
//
// # When to use
//
// Token bucket is well-suited to scenarios where short bursts of traffic are
// acceptable (up to Capacity requests instantaneously) but the sustained
// throughput must stay within RefillRate / RefillInterval.
package tokenbucket

import (
	"context"
	"math"
	"sync"
	"time"

	ratelimiter "rate-limiter"
	"rate-limiter/internal/clock"
)

// Options configures a TokenBucket limiter.
type Options struct {
	// Capacity is the maximum number of tokens the bucket can hold.
	// This determines the maximum burst size.
	// Must be > 0.
	Capacity int64

	// RefillRate is the number of tokens added every RefillInterval.
	// Must be > 0.
	RefillRate int64

	// RefillInterval is how often RefillRate tokens are added to the bucket.
	// Must be > 0.
	RefillInterval time.Duration

	// Clock is the time source used internally. Defaults to clock.Real{}.
	// Override in tests to control time.
	Clock clock.Clock
}

// state holds the per-key bucket state.
type state struct {
	tokens    float64
	lastRefil time.Time
}

// TokenBucket is a rate limiter based on the token bucket algorithm.
// It is safe for concurrent use by multiple goroutines.
type TokenBucket struct {
	opts Options
	mu   sync.Mutex
	keys map[string]*state
}

// New creates a new TokenBucket with the given options.
func New(opts Options) (*TokenBucket, error) {
	if opts.Capacity <= 0 {
		return nil, errorf("tokenbucket: Capacity must be > 0")
	}
	if opts.RefillRate <= 0 {
		return nil, errorf("tokenbucket: RefillRate must be > 0")
	}
	if opts.RefillInterval <= 0 {
		return nil, errorf("tokenbucket: RefillInterval must be > 0")
	}
	if opts.Clock == nil {
		opts.Clock = clock.Real{}
	}
	return &TokenBucket{
		opts: opts,
		keys: make(map[string]*state),
	}, nil
}

// Allow checks whether one request for key is permitted.
func (tb *TokenBucket) Allow(ctx context.Context, key string) (ratelimiter.Result, error) {
	return tb.AllowN(ctx, key, 1)
}

// AllowN checks whether n requests for key are permitted at once.
func (tb *TokenBucket) AllowN(_ context.Context, key string, n int64) (ratelimiter.Result, error) {
	tb.mu.Lock()
	defer tb.mu.Unlock()

	now := tb.opts.Clock.Now()
	s, ok := tb.keys[key]
	if !ok {
		s = &state{
			tokens:    float64(tb.opts.Capacity),
			lastRefil: now,
		}
		tb.keys[key] = s
	}

	// Calculate tokens to add based on elapsed time.
	elapsed := now.Sub(s.lastRefil)
	tokensPerNs := float64(tb.opts.RefillRate) / float64(tb.opts.RefillInterval)
	add := elapsed.Seconds() * tokensPerNs * float64(time.Second)
	// elapsed is in nanoseconds via Sub; use direct ratio.
	add = float64(elapsed) / float64(tb.opts.RefillInterval) * float64(tb.opts.RefillRate)
	s.tokens = math.Min(s.tokens+add, float64(tb.opts.Capacity))
	s.lastRefil = now

	capacity := float64(tb.opts.Capacity)
	requested := float64(n)

	if s.tokens >= requested {
		s.tokens -= requested
		remaining := int64(math.Floor(s.tokens))
		// Time until bucket is full again.
		tokensNeeded := capacity - s.tokens
		refillTime := time.Duration(tokensNeeded/float64(tb.opts.RefillRate)*float64(tb.opts.RefillInterval))
		return ratelimiter.Result{
			Allowed:   true,
			Remaining: remaining,
			ResetAt:   now.Add(refillTime),
		}, nil
	}

	// Denied: calculate how long until enough tokens accumulate.
	deficit := requested - s.tokens
	retryAfter := time.Duration(deficit / float64(tb.opts.RefillRate) * float64(tb.opts.RefillInterval))
	return ratelimiter.Result{
		Allowed:    false,
		Remaining:  0,
		RetryAfter: retryAfter,
		ResetAt:    now.Add(retryAfter),
	}, ratelimiter.ErrRateLimitExceeded
}

// Close releases resources. TokenBucket has no background goroutines, so this
// is a no-op provided for interface compliance.
func (tb *TokenBucket) Close() error { return nil }

func errorf(msg string) error {
	return &configError{msg}
}

type configError struct{ msg string }

func (e *configError) Error() string { return e.msg }

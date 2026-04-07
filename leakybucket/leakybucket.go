// Package leakybucket implements the leaky bucket rate limiting algorithm.
//
// # How it works
//
// Imagine a bucket with a small hole at the bottom. Requests pour in from the
// top (at arbitrary rates) and leak out the bottom at a constant LeakRate.
// If the bucket overflows (more requests than Capacity), the excess is dropped.
//
// This implementation models the bucket as a "water level":
//   - Each allowed request raises the level by 1 (or N).
//   - The level drains at LeakRate requests per second continuously.
//   - A request is denied when level + n > Capacity.
//
// # When to use
//
// Leaky bucket enforces a strictly smooth output rate. Unlike token bucket,
// there is no concept of accumulated credit — bursts are absorbed into the
// queue up to Capacity, but the processing rate never exceeds LeakRate.
// Choose this when downstream systems cannot handle any burstiness.
package leakybucket

import (
	"context"
	"math"
	"sync"
	"time"

	ratelimiter "rate-limiter"
	"rate-limiter/internal/clock"
)

// Options configures a LeakyBucket limiter.
type Options struct {
	// Capacity is the maximum number of requests the bucket can queue.
	// Must be > 0.
	Capacity int64

	// LeakRate is the number of requests processed per second.
	// Must be > 0.
	LeakRate float64

	// Clock is the time source. Defaults to clock.Real{}.
	Clock clock.Clock
}

// state holds per-key bucket state.
type state struct {
	level    float64   // current water level (queued requests)
	lastLeak time.Time // when we last drained the bucket
}

// LeakyBucket is a rate limiter based on the leaky bucket algorithm.
// It is safe for concurrent use by multiple goroutines.
type LeakyBucket struct {
	opts Options
	mu   sync.Mutex
	keys map[string]*state
}

// New creates a new LeakyBucket with the given options.
func New(opts Options) (*LeakyBucket, error) {
	if opts.Capacity <= 0 {
		return nil, &configError{"leakybucket: Capacity must be > 0"}
	}
	if opts.LeakRate <= 0 {
		return nil, &configError{"leakybucket: LeakRate must be > 0"}
	}
	if opts.Clock == nil {
		opts.Clock = clock.Real{}
	}
	return &LeakyBucket{
		opts: opts,
		keys: make(map[string]*state),
	}, nil
}

// Allow checks whether one request for key is permitted.
func (lb *LeakyBucket) Allow(ctx context.Context, key string) (ratelimiter.Result, error) {
	return lb.AllowN(ctx, key, 1)
}

// AllowN checks whether n requests for key are permitted at once.
func (lb *LeakyBucket) AllowN(_ context.Context, key string, n int64) (ratelimiter.Result, error) {
	lb.mu.Lock()
	defer lb.mu.Unlock()

	now := lb.opts.Clock.Now()
	s, ok := lb.keys[key]
	if !ok {
		s = &state{level: 0, lastLeak: now}
		lb.keys[key] = s
	}

	// Drain the bucket based on elapsed time.
	elapsed := now.Sub(s.lastLeak).Seconds()
	leaked := elapsed * lb.opts.LeakRate
	s.level = math.Max(0, s.level-leaked)
	s.lastLeak = now

	capacity := float64(lb.opts.Capacity)
	requested := float64(n)

	if s.level+requested <= capacity {
		s.level += requested
		remaining := int64(math.Floor(capacity - s.level))
		// Time until bucket drains to empty.
		drainTime := time.Duration(s.level / lb.opts.LeakRate * float64(time.Second))
		return ratelimiter.Result{
			Allowed:   true,
			Remaining: remaining,
			ResetAt:   now.Add(drainTime),
		}, nil
	}

	// Denied: time until enough space opens up for n requests.
	overflow := s.level + requested - capacity
	retryAfter := time.Duration(overflow / lb.opts.LeakRate * float64(time.Second))
	return ratelimiter.Result{
		Allowed:    false,
		Remaining:  0,
		RetryAfter: retryAfter,
		ResetAt:    now.Add(retryAfter),
	}, ratelimiter.ErrRateLimitExceeded
}

// Close is a no-op. LeakyBucket holds no background goroutines.
func (lb *LeakyBucket) Close() error { return nil }

type configError struct{ msg string }

func (e *configError) Error() string { return e.msg }

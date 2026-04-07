// Package fixedwindow implements the fixed window counter rate limiting algorithm.
//
// # How it works
//
// Time is divided into fixed, non-overlapping windows of size WindowSize
// (e.g. 1 minute). A counter is maintained per key per window. When a request
// arrives, the current window is determined, the counter is incremented, and
// the request is allowed if the counter does not exceed Limit. At the start
// of each new window the counter resets to zero.
//
// # Trade-offs
//
// Fixed window is simple and memory-efficient, but it has a well-known
// boundary spike problem: a client can send Limit requests at the end of one
// window and Limit more at the start of the next, effectively sending 2×Limit
// requests in a span shorter than WindowSize. Use sliding window algorithms
// when this is unacceptable.
//
// # When to use
//
// Fixed window is appropriate when approximate rate limiting is acceptable and
// you want the lowest possible overhead per request (a single counter lookup
// and increment).
package fixedwindow

import (
	"context"
	"sync"
	"time"

	ratelimiter "rate-limiter"
	"rate-limiter/internal/clock"
)

// Options configures a FixedWindow limiter.
type Options struct {
	// Limit is the maximum number of requests allowed per window.
	// Must be > 0.
	Limit int64

	// WindowSize is the duration of each fixed window (e.g. time.Minute).
	// Must be > 0.
	WindowSize time.Duration

	// Clock is the time source. Defaults to clock.Real{}.
	Clock clock.Clock
}

// windowState tracks the counter for one key within one window.
type windowState struct {
	count       int64
	windowStart time.Time
}

// FixedWindow is a rate limiter based on the fixed window counter algorithm.
// It is safe for concurrent use by multiple goroutines.
type FixedWindow struct {
	opts Options
	mu   sync.Mutex
	keys map[string]*windowState
}

// New creates a new FixedWindow with the given options.
func New(opts Options) (*FixedWindow, error) {
	if opts.Limit <= 0 {
		return nil, &configError{"fixedwindow: Limit must be > 0"}
	}
	if opts.WindowSize <= 0 {
		return nil, &configError{"fixedwindow: WindowSize must be > 0"}
	}
	if opts.Clock == nil {
		opts.Clock = clock.Real{}
	}
	return &FixedWindow{
		opts: opts,
		keys: make(map[string]*windowState),
	}, nil
}

// currentWindowStart returns the start of the window that contains t.
func (fw *FixedWindow) currentWindowStart(t time.Time) time.Time {
	// Truncate to window boundary using Unix nanoseconds.
	ns := t.UnixNano()
	windowNs := fw.opts.WindowSize.Nanoseconds()
	return time.Unix(0, ns-(ns%windowNs)).UTC()
}

// Allow checks whether one request for key is permitted.
func (fw *FixedWindow) Allow(ctx context.Context, key string) (ratelimiter.Result, error) {
	return fw.AllowN(ctx, key, 1)
}

// AllowN checks whether n requests for key are permitted at once.
func (fw *FixedWindow) AllowN(_ context.Context, key string, n int64) (ratelimiter.Result, error) {
	fw.mu.Lock()
	defer fw.mu.Unlock()

	now := fw.opts.Clock.Now()
	windowStart := fw.currentWindowStart(now)
	windowEnd := windowStart.Add(fw.opts.WindowSize)

	s, ok := fw.keys[key]
	if !ok || !s.windowStart.Equal(windowStart) {
		// New key or new window: reset counter.
		s = &windowState{windowStart: windowStart}
		fw.keys[key] = s
	}

	if s.count+n > fw.opts.Limit {
		retryAfter := windowEnd.Sub(now)
		return ratelimiter.Result{
			Allowed:    false,
			Remaining:  max(0, fw.opts.Limit-s.count),
			RetryAfter: retryAfter,
			ResetAt:    windowEnd,
		}, ratelimiter.ErrRateLimitExceeded
	}

	s.count += n
	return ratelimiter.Result{
		Allowed:   true,
		Remaining: fw.opts.Limit - s.count,
		ResetAt:   windowEnd,
	}, nil
}

// Close is a no-op. FixedWindow holds no background goroutines.
func (fw *FixedWindow) Close() error { return nil }

func max(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

type configError struct{ msg string }

func (e *configError) Error() string { return e.msg }

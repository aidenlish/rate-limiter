// Package slidingcounter implements the sliding window counter rate limiting
// algorithm.
//
// # How it works
//
// This algorithm approximates a sliding window using only two fixed window
// counters — the previous window and the current window — plus a weighted
// interpolation. For a request arriving at time t within the current window:
//
//	weight  = elapsed fraction of the current window  (0.0 – 1.0)
//	estimate = previousCount×(1−weight) + currentCount
//
// If estimate + n ≤ Limit, the request is allowed and currentCount is
// incremented by n.
//
// # Trade-offs
//
// Sliding window counter gives much better accuracy than fixed window (it
// smooths the boundary spike) at a fraction of the memory cost of sliding
// window log (only two counters per key, regardless of Limit). The
// interpolation is an approximation: it assumes requests in the previous
// window were evenly distributed, which means occasional small over- or
// under-counting.
//
// # When to use
//
// Sliding window counter is the recommended default for most production rate
// limiters. It balances accuracy, memory efficiency, and computational cost,
// and maps cleanly to atomic Redis operations for distributed deployments.
package slidingcounter

import (
	"context"
	"sync"
	"time"

	ratelimiter "rate-limiter"
	"rate-limiter/internal/clock"
)

// Options configures a SlidingCounter limiter.
type Options struct {
	// Limit is the maximum number of requests allowed within any WindowSize
	// duration (approximated by the weighted interpolation).
	// Must be > 0.
	Limit int64

	// WindowSize is the duration of each window (e.g. time.Minute).
	// Must be > 0.
	WindowSize time.Duration

	// Clock is the time source. Defaults to clock.Real{}.
	Clock clock.Clock
}

// windowPair holds counters for the previous and current fixed windows.
type windowPair struct {
	previousCount int64
	currentCount  int64
	windowStart   time.Time // start of the current window
}

// SlidingCounter is a rate limiter based on the sliding window counter
// algorithm. It is safe for concurrent use by multiple goroutines.
type SlidingCounter struct {
	opts Options
	mu   sync.Mutex
	keys map[string]*windowPair
}

// New creates a new SlidingCounter with the given options.
func New(opts Options) (*SlidingCounter, error) {
	if opts.Limit <= 0 {
		return nil, &configError{"slidingcounter: Limit must be > 0"}
	}
	if opts.WindowSize <= 0 {
		return nil, &configError{"slidingcounter: WindowSize must be > 0"}
	}
	if opts.Clock == nil {
		opts.Clock = clock.Real{}
	}
	return &SlidingCounter{
		opts: opts,
		keys: make(map[string]*windowPair),
	}, nil
}

// currentWindowStart returns the start time of the window containing t.
func (sc *SlidingCounter) currentWindowStart(t time.Time) time.Time {
	ns := t.UnixNano()
	windowNs := sc.opts.WindowSize.Nanoseconds()
	return time.Unix(0, ns-(ns%windowNs)).UTC()
}

// Allow checks whether one request for key is permitted.
func (sc *SlidingCounter) Allow(ctx context.Context, key string) (ratelimiter.Result, error) {
	return sc.AllowN(ctx, key, 1)
}

// AllowN checks whether n requests for key are permitted at once.
func (sc *SlidingCounter) AllowN(_ context.Context, key string, n int64) (ratelimiter.Result, error) {
	sc.mu.Lock()
	defer sc.mu.Unlock()

	now := sc.opts.Clock.Now()
	windowStart := sc.currentWindowStart(now)
	windowEnd := windowStart.Add(sc.opts.WindowSize)

	pair, ok := sc.keys[key]
	if !ok {
		pair = &windowPair{windowStart: windowStart}
		sc.keys[key] = pair
	}

	switch {
	case pair.windowStart.Equal(windowStart):
		// Same window: no rotation needed.

	case pair.windowStart.Equal(windowStart.Add(-sc.opts.WindowSize)):
		// Current window became the previous; reset current.
		pair.previousCount = pair.currentCount
		pair.currentCount = 0
		pair.windowStart = windowStart

	default:
		// Two or more windows have passed: previous window has fully aged out.
		pair.previousCount = 0
		pair.currentCount = 0
		pair.windowStart = windowStart
	}

	// Weighted estimate of requests in the sliding window ending at now.
	elapsed := now.Sub(windowStart)
	weight := float64(elapsed) / float64(sc.opts.WindowSize) // [0, 1)
	estimate := float64(pair.previousCount)*(1-weight) + float64(pair.currentCount)

	if estimate+float64(n) > float64(sc.opts.Limit) {
		// RetryAfter: time until estimate drops enough to allow n requests.
		// As time advances by dt, weight increases by dt/WindowSize, so the
		// previous window's contribution decreases.
		// We need: prev*(1-(weight+dt/W)) + current <= Limit - n
		// => dt >= (estimate + n - Limit) * W / prev   (when prev > 0)
		var retryAfter time.Duration
		if pair.previousCount > 0 {
			excess := estimate + float64(n) - float64(sc.opts.Limit)
			dtNs := excess * float64(sc.opts.WindowSize) / float64(pair.previousCount)
			retryAfter = time.Duration(dtNs)
		} else {
			// No previous count contributing: must wait for new window.
			retryAfter = windowEnd.Sub(now)
		}
		if retryAfter < 0 {
			retryAfter = 0
		}
		remaining := int64(float64(sc.opts.Limit)-estimate)
		if remaining < 0 {
			remaining = 0
		}
		return ratelimiter.Result{
			Allowed:    false,
			Remaining:  remaining,
			RetryAfter: retryAfter,
			ResetAt:    now.Add(retryAfter),
		}, ratelimiter.ErrRateLimitExceeded
	}

	pair.currentCount += n
	remaining := int64(float64(sc.opts.Limit) - estimate - float64(n))
	if remaining < 0 {
		remaining = 0
	}
	return ratelimiter.Result{
		Allowed:   true,
		Remaining: remaining,
		ResetAt:   windowEnd,
	}, nil
}

// Close is a no-op. SlidingCounter holds no background goroutines.
func (sc *SlidingCounter) Close() error { return nil }

type configError struct{ msg string }

func (e *configError) Error() string { return e.msg }

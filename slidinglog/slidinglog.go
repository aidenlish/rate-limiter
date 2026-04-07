// Package slidinglog implements the sliding window log rate limiting algorithm.
//
// # How it works
//
// Every accepted request's timestamp is recorded in a per-key log. On each
// incoming request, timestamps older than now−WindowSize are pruned, and the
// remaining log length is the current request count. If log length + n ≤ Limit,
// the request is allowed and its timestamp is appended; otherwise it is denied.
//
// # Trade-offs
//
// Sliding window log is the most accurate of all rate limiting algorithms: it
// considers the exact distribution of requests over any sliding window, with
// no boundary spike problem. The cost is memory — every request consumes one
// entry in the log until it ages out. At high throughput this can be
// significant (Limit entries per key at steady state).
//
// # When to use
//
// Use sliding window log when accuracy is paramount and Limit is small
// (e.g. API tier limits of hundreds of requests per minute per user). Avoid
// it for high-throughput global limiters where memory is a concern.
package slidinglog

import (
	"context"
	"sync"
	"time"

	ratelimiter "rate-limiter"
	"rate-limiter/internal/clock"
)

// Options configures a SlidingLog limiter.
type Options struct {
	// Limit is the maximum number of requests allowed within any WindowSize
	// duration.
	// Must be > 0.
	Limit int64

	// WindowSize is the duration of the sliding window (e.g. time.Minute).
	// Must be > 0.
	WindowSize time.Duration

	// Clock is the time source. Defaults to clock.Real{}.
	Clock clock.Clock
}

// SlidingLog is a rate limiter based on the sliding window log algorithm.
// It is safe for concurrent use by multiple goroutines.
type SlidingLog struct {
	opts Options
	mu   sync.Mutex
	keys map[string][]time.Time // per-key sorted timestamp log
}

// New creates a new SlidingLog with the given options.
func New(opts Options) (*SlidingLog, error) {
	if opts.Limit <= 0 {
		return nil, &configError{"slidinglog: Limit must be > 0"}
	}
	if opts.WindowSize <= 0 {
		return nil, &configError{"slidinglog: WindowSize must be > 0"}
	}
	if opts.Clock == nil {
		opts.Clock = clock.Real{}
	}
	return &SlidingLog{
		opts: opts,
		keys: make(map[string][]time.Time),
	}, nil
}

// Allow checks whether one request for key is permitted.
func (sl *SlidingLog) Allow(ctx context.Context, key string) (ratelimiter.Result, error) {
	return sl.AllowN(ctx, key, 1)
}

// AllowN checks whether n requests for key are permitted at once.
func (sl *SlidingLog) AllowN(_ context.Context, key string, n int64) (ratelimiter.Result, error) {
	sl.mu.Lock()
	defer sl.mu.Unlock()

	now := sl.opts.Clock.Now()
	windowStart := now.Add(-sl.opts.WindowSize)

	log := sl.keys[key]
	// Prune timestamps outside the current window (binary search for cutoff).
	log = pruneOlderThan(log, windowStart)

	currentCount := int64(len(log))

	if currentCount+n > sl.opts.Limit {
		var retryAfter time.Duration
		if len(log) > 0 {
			// Oldest entry in the log will age out, making room.
			retryAfter = log[0].Add(sl.opts.WindowSize).Sub(now)
			if retryAfter < 0 {
				retryAfter = 0
			}
		}
		sl.keys[key] = log
		return ratelimiter.Result{
			Allowed:    false,
			Remaining:  max(0, sl.opts.Limit-currentCount),
			RetryAfter: retryAfter,
			ResetAt:    now.Add(retryAfter),
		}, ratelimiter.ErrRateLimitExceeded
	}

	// Append n timestamps for this request.
	for i := int64(0); i < n; i++ {
		log = append(log, now)
	}
	sl.keys[key] = log

	return ratelimiter.Result{
		Allowed:   true,
		Remaining: sl.opts.Limit - currentCount - n,
		ResetAt:   now.Add(sl.opts.WindowSize),
	}, nil
}

// Close is a no-op. SlidingLog holds no background goroutines.
func (sl *SlidingLog) Close() error { return nil }

// pruneOlderThan removes timestamps strictly before cutoff from the sorted
// slice and returns the trimmed slice. The original slice is never modified.
func pruneOlderThan(log []time.Time, cutoff time.Time) []time.Time {
	i := 0
	for i < len(log) && log[i].Before(cutoff) {
		i++
	}
	return log[i:]
}

func max(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

type configError struct{ msg string }

func (e *configError) Error() string { return e.msg }

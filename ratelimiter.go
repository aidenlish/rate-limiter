// Package ratelimiter defines the common interface and types used by all
// rate limiting algorithm implementations in this module.
//
// Each algorithm lives in its own sub-package (tokenbucket, leakybucket,
// fixedwindow, slidinglog, slidingcounter) and satisfies the RateLimiter
// interface defined here.
//
// Designed for extension into a distributed service: algorithms keep their
// state behind a StateStore interface (see package store), so swapping the
// in-process memory store for a Redis store requires zero algorithm changes.
package ratelimiter

import (
	"context"
	"errors"
	"time"
)

// ErrRateLimitExceeded is returned by Allow/AllowN when the request is denied.
var ErrRateLimitExceeded = errors.New("rate limit exceeded")

// Result carries the outcome of an Allow call along with metadata that callers
// can use to set standard HTTP rate-limit response headers.
type Result struct {
	// Allowed reports whether the request was permitted.
	Allowed bool

	// Remaining is the number of tokens or requests still available in the
	// current window after this call.
	Remaining int64

	// RetryAfter is how long the caller should wait before retrying a denied
	// request. Zero when Allowed is true.
	RetryAfter time.Duration

	// ResetAt is when the current window or token supply will fully reset.
	ResetAt time.Time
}

// RateLimiter is the single interface that every algorithm implements.
// The key parameter identifies the subject being rate-limited (user ID,
// IP address, API key, tenant, etc.). An empty string means "global".
//
// All implementations are safe for concurrent use by multiple goroutines.
type RateLimiter interface {
	// Allow checks whether one request identified by key is permitted.
	Allow(ctx context.Context, key string) (Result, error)

	// AllowN checks whether n requests identified by key are permitted at once.
	// Useful for bulk operations or weighted requests (e.g. large payloads).
	AllowN(ctx context.Context, key string, n int64) (Result, error)

	// Close releases any resources held by the limiter (background goroutines,
	// timers, store connections). After Close, behaviour is undefined.
	Close() error
}

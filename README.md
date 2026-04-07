# rate-limiter

A Go library implementing five production-grade rate limiting algorithms behind a single common interface. Built for local use today and designed to extend into a distributed service with a Redis-backed store without changing any algorithm code.

## Algorithms

| Package | Algorithm | Memory per key | Burst |
|---|---|---|---|
| `tokenbucket` | Token Bucket | O(1) | Yes — up to `Capacity` |
| `leakybucket` | Leaky Bucket | O(1) | Absorbed into queue |
| `fixedwindow` | Fixed Window Counter | O(1) | Boundary spike risk |
| `slidinglog` | Sliding Window Log | O(`Limit`) | No |
| `slidingcounter` | Sliding Window Counter | O(1) | No (approximated) |

### Which one to pick

- **Token Bucket** — general-purpose API rate limiting where short bursts are acceptable. Tokens accumulate when idle, so a quiet client can burst up to `Capacity` requests at once.
- **Leaky Bucket** — when downstream systems cannot handle any burstiness. Requests are processed at a strictly constant `LeakRate` regardless of arrival pattern.
- **Fixed Window Counter** — lowest overhead per request. Acceptable when approximate enforcement is fine. Be aware of the boundary spike: a client can send `2×Limit` requests in a window smaller than `WindowSize` by straddling the boundary.
- **Sliding Window Log** — most accurate algorithm; no boundary spike. Stores every request timestamp until it ages out, so memory scales with `Limit`. Best for per-user limits in the hundreds.
- **Sliding Window Counter** — recommended default. Approximates a sliding window using only two counters (previous and current window), weighted by the elapsed fraction of the current window. Accurate enough for production; maps cleanly to atomic Redis operations.

## Interface

Every algorithm implements `ratelimiter.RateLimiter`:

```go
type RateLimiter interface {
    Allow(ctx context.Context, key string) (Result, error)
    AllowN(ctx context.Context, key string, n int64) (Result, error)
    Close() error
}
```

The `key` parameter identifies the subject being limited (user ID, IP address, API key, etc.). An empty string means global.

`Allow` returns a `Result` with enough metadata to populate standard HTTP rate-limit headers:

```go
type Result struct {
    Allowed    bool
    Remaining  int64         // tokens/requests left in the current window
    RetryAfter time.Duration // how long to wait on denial; zero when allowed
    ResetAt    time.Time     // when the window or token supply resets
}
```

On denial, `Allow`/`AllowN` also returns `ratelimiter.ErrRateLimitExceeded`.

## Usage

### Token Bucket

```go
import "rate-limiter/tokenbucket"

limiter, err := tokenbucket.New(tokenbucket.Options{
    Capacity:       100,           // max burst size
    RefillRate:     10,            // tokens added per interval
    RefillInterval: time.Second,   // → 10 req/sec sustained
})

res, err := limiter.Allow(ctx, userID)
if err != nil {
    // http.StatusTooManyRequests
    w.Header().Set("Retry-After", res.RetryAfter.String())
    return
}
```

### Leaky Bucket

```go
import "rate-limiter/leakybucket"

limiter, err := leakybucket.New(leakybucket.Options{
    Capacity: 50,   // max queue depth
    LeakRate: 10,   // requests processed per second
})

res, err := limiter.Allow(ctx, userID)
```

### Fixed Window Counter

```go
import "rate-limiter/fixedwindow"

limiter, err := fixedwindow.New(fixedwindow.Options{
    Limit:      1000,
    WindowSize: time.Minute,
})

res, err := limiter.Allow(ctx, userID)
```

### Sliding Window Log

```go
import "rate-limiter/slidinglog"

limiter, err := slidinglog.New(slidinglog.Options{
    Limit:      100,
    WindowSize: time.Minute,
})

res, err := limiter.Allow(ctx, userID)
```

### Sliding Window Counter

```go
import "rate-limiter/slidingcounter"

limiter, err := slidingcounter.New(slidingcounter.Options{
    Limit:      1000,
    WindowSize: time.Minute,
})

res, err := limiter.Allow(ctx, userID)
```

### Algorithm-agnostic handler

Because every algorithm satisfies `ratelimiter.RateLimiter`, you can write middleware once and swap algorithms via configuration:

```go
func NewMiddleware(limiter ratelimiter.RateLimiter) http.Handler {
    return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
        res, err := limiter.Allow(r.Context(), r.Header.Get("X-User-ID"))
        w.Header().Set("X-RateLimit-Remaining", strconv.FormatInt(res.Remaining, 10))
        w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(res.ResetAt.Unix(), 10))
        if err != nil {
            w.Header().Set("Retry-After", strconv.Itoa(int(res.RetryAfter.Seconds())))
            http.Error(w, "rate limit exceeded", http.StatusTooManyRequests)
            return
        }
        next.ServeHTTP(w, r)
    })
}
```

## Project structure

```
rate-limiter/
├── ratelimiter.go          # RateLimiter interface, Result, ErrRateLimitExceeded
├── tokenbucket/
├── leakybucket/
├── fixedwindow/
├── slidinglog/
├── slidingcounter/
└── internal/
    └── clock/              # Clock interface + Mock for deterministic tests
```

## Testing

```
go test ./...
```

All implementations use a `clock.Clock` interface internally, so tests control time directly — no real sleeps, no flaky timing.

## Extending to a distributed service

The current implementations keep state in process. The planned path to a distributed deployment:

1. Implement `store/redis/` satisfying a `StateStore` interface using atomic Redis commands (`INCRBY` + `EXPIRE` for counters, `ZADD`/`ZCOUNT` for the sliding log).
2. Pass the Redis store into each algorithm via its `Options.Store` field.
3. Wrap the `RateLimiter` interface behind a gRPC or HTTP service.

No algorithm code changes are required. The `StateStore` interface is designed so that all five algorithms map to operations Redis can execute atomically.

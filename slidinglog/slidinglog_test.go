package slidinglog_test

import (
	"context"
	"testing"
	"time"

	"rate-limiter/internal/clock"
	"rate-limiter/slidinglog"
)

var ctx = context.Background()

func newClock() *clock.Mock {
	return clock.NewMock(time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC))
}

func TestNew_validation(t *testing.T) {
	tests := []struct {
		name string
		opts slidinglog.Options
	}{
		{"zero limit", slidinglog.Options{Limit: 0, WindowSize: time.Minute}},
		{"zero window", slidinglog.Options{Limit: 10, WindowSize: 0}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := slidinglog.New(tc.opts)
			if err == nil {
				t.Fatal("expected error")
			}
		})
	}
}

func TestAllow_withinLimit(t *testing.T) {
	clk := newClock()
	sl, _ := slidinglog.New(slidinglog.Options{
		Limit:      3,
		WindowSize: time.Minute,
		Clock:      clk,
	})

	for i := 0; i < 3; i++ {
		res, err := sl.Allow(ctx, "u")
		if err != nil || !res.Allowed {
			t.Fatalf("request %d should be allowed: %v", i+1, err)
		}
	}
	res, err := sl.Allow(ctx, "u")
	if err == nil || res.Allowed {
		t.Fatal("4th request should be denied")
	}
}

func TestAllow_oldTimestampsPruned(t *testing.T) {
	clk := newClock()
	sl, _ := slidinglog.New(slidinglog.Options{
		Limit:      2,
		WindowSize: time.Minute,
		Clock:      clk,
	})

	sl.Allow(ctx, "u")
	sl.Allow(ctx, "u")
	if res, _ := sl.Allow(ctx, "u"); res.Allowed {
		t.Fatal("should be denied with full log")
	}

	// Move past the window: earlier timestamps age out.
	clk.Advance(time.Minute + time.Millisecond)
	res, err := sl.Allow(ctx, "u")
	if err != nil || !res.Allowed {
		t.Fatalf("should be allowed after old entries expire: %v", err)
	}
}

func TestAllow_slidingNotFixed(t *testing.T) {
	// Verifies no boundary spike: 2 requests at t=0, then 2 more at t=59s.
	// At t=60s + 1ms, the t=0 requests age out but t=59s ones remain.
	clk := newClock()
	sl, _ := slidinglog.New(slidinglog.Options{
		Limit:      2,
		WindowSize: time.Minute,
		Clock:      clk,
	})

	sl.Allow(ctx, "u")
	sl.Allow(ctx, "u")

	clk.Advance(59 * time.Second)
	// Both t=0 entries are still within the window — should be denied.
	if res, _ := sl.Allow(ctx, "u"); res.Allowed {
		t.Fatal("should still be denied at t=59s")
	}

	// At t=60s+1ms, the t=0 entries age out; 2 slots open.
	clk.Advance(time.Second + time.Millisecond)
	res, err := sl.Allow(ctx, "u")
	if err != nil || !res.Allowed {
		t.Fatalf("should be allowed after oldest entries age out: %v", err)
	}
}

func TestAllow_retryAfterPoints_toOldestEntry(t *testing.T) {
	clk := newClock()
	sl, _ := slidinglog.New(slidinglog.Options{
		Limit:      1,
		WindowSize: time.Minute,
		Clock:      clk,
	})

	sl.Allow(ctx, "u") // t=0
	clk.Advance(10 * time.Second)
	res, _ := sl.Allow(ctx, "u") // denied at t=10s
	// Oldest entry is at t=0; it ages out at t=60s; retry after 50s.
	if res.RetryAfter < 49*time.Second || res.RetryAfter > 51*time.Second {
		t.Fatalf("unexpected RetryAfter: %v", res.RetryAfter)
	}
}

func TestAllow_independentKeys(t *testing.T) {
	clk := newClock()
	sl, _ := slidinglog.New(slidinglog.Options{
		Limit:      1,
		WindowSize: time.Minute,
		Clock:      clk,
	})

	sl.Allow(ctx, "a")
	res, err := sl.Allow(ctx, "b")
	if err != nil || !res.Allowed {
		t.Fatal("key 'b' should be independent")
	}
}

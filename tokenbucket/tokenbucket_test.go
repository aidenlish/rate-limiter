package tokenbucket_test

import (
	"context"
	"testing"
	"time"

	"rate-limiter/internal/clock"
	"rate-limiter/tokenbucket"
)

var ctx = context.Background()

func newClock() *clock.Mock {
	return clock.NewMock(time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC))
}

func TestNew_validation(t *testing.T) {
	tests := []struct {
		name string
		opts tokenbucket.Options
	}{
		{"zero capacity", tokenbucket.Options{Capacity: 0, RefillRate: 1, RefillInterval: time.Second}},
		{"zero refill rate", tokenbucket.Options{Capacity: 10, RefillRate: 0, RefillInterval: time.Second}},
		{"zero refill interval", tokenbucket.Options{Capacity: 10, RefillRate: 1, RefillInterval: 0}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := tokenbucket.New(tc.opts)
			if err == nil {
				t.Fatal("expected error, got nil")
			}
		})
	}
}

func TestAllow_basic(t *testing.T) {
	clk := newClock()
	tb, _ := tokenbucket.New(tokenbucket.Options{
		Capacity:       5,
		RefillRate:     1,
		RefillInterval: time.Second,
		Clock:          clk,
	})

	for i := 0; i < 5; i++ {
		res, err := tb.Allow(ctx, "user1")
		if err != nil {
			t.Fatalf("request %d: unexpected error: %v", i+1, err)
		}
		if !res.Allowed {
			t.Fatalf("request %d: expected allowed", i+1)
		}
	}
	// Bucket is now empty.
	res, err := tb.Allow(ctx, "user1")
	if err == nil {
		t.Fatal("expected ErrRateLimitExceeded")
	}
	if res.Allowed {
		t.Fatal("expected not allowed")
	}
	if res.RetryAfter <= 0 {
		t.Fatal("expected positive RetryAfter")
	}
}

func TestAllow_refillAfterTime(t *testing.T) {
	clk := newClock()
	tb, _ := tokenbucket.New(tokenbucket.Options{
		Capacity:       5,
		RefillRate:     5,
		RefillInterval: time.Second,
		Clock:          clk,
	})

	// Drain the bucket.
	for i := 0; i < 5; i++ {
		tb.Allow(ctx, "u")
	}
	if res, _ := tb.Allow(ctx, "u"); res.Allowed {
		t.Fatal("bucket should be empty")
	}

	// Advance 1 second: 5 tokens refilled, filling capacity.
	clk.Advance(time.Second)
	res, err := tb.Allow(ctx, "u")
	if err != nil || !res.Allowed {
		t.Fatalf("expected allowed after refill: %v", err)
	}
}

func TestAllowN_bulk(t *testing.T) {
	clk := newClock()
	tb, _ := tokenbucket.New(tokenbucket.Options{
		Capacity:       10,
		RefillRate:     1,
		RefillInterval: time.Second,
		Clock:          clk,
	})

	res, err := tb.AllowN(ctx, "u", 10)
	if err != nil || !res.Allowed {
		t.Fatal("expected AllowN(10) to succeed with full bucket")
	}
	res, err = tb.AllowN(ctx, "u", 1)
	if err == nil || res.Allowed {
		t.Fatal("expected AllowN(1) to fail on empty bucket")
	}
}

func TestAllow_independentKeys(t *testing.T) {
	clk := newClock()
	tb, _ := tokenbucket.New(tokenbucket.Options{
		Capacity:       2,
		RefillRate:     1,
		RefillInterval: time.Second,
		Clock:          clk,
	})

	tb.Allow(ctx, "a")
	tb.Allow(ctx, "a")
	// "a" is exhausted but "b" should still have its full bucket.
	res, err := tb.Allow(ctx, "b")
	if err != nil || !res.Allowed {
		t.Fatal("key 'b' should be independent of 'a'")
	}
}

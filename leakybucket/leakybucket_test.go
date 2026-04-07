package leakybucket_test

import (
	"context"
	"testing"
	"time"

	"rate-limiter/internal/clock"
	"rate-limiter/leakybucket"
)

var ctx = context.Background()

func newClock() *clock.Mock {
	return clock.NewMock(time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC))
}

func TestNew_validation(t *testing.T) {
	tests := []struct {
		name string
		opts leakybucket.Options
	}{
		{"zero capacity", leakybucket.Options{Capacity: 0, LeakRate: 1}},
		{"zero leak rate", leakybucket.Options{Capacity: 10, LeakRate: 0}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := leakybucket.New(tc.opts)
			if err == nil {
				t.Fatal("expected error, got nil")
			}
		})
	}
}

func TestAllow_fillAndOverflow(t *testing.T) {
	clk := newClock()
	lb, _ := leakybucket.New(leakybucket.Options{
		Capacity:  3,
		LeakRate:  1, // 1 req/sec
		Clock:     clk,
	})

	for i := 0; i < 3; i++ {
		res, err := lb.Allow(ctx, "u")
		if err != nil || !res.Allowed {
			t.Fatalf("request %d should be allowed: %v", i+1, err)
		}
	}
	// Bucket full — next should be denied.
	res, err := lb.Allow(ctx, "u")
	if err == nil || res.Allowed {
		t.Fatal("expected denial when bucket is full")
	}
	if res.RetryAfter <= 0 {
		t.Fatal("expected positive RetryAfter")
	}
}

func TestAllow_leaksOverTime(t *testing.T) {
	clk := newClock()
	lb, _ := leakybucket.New(leakybucket.Options{
		Capacity:  2,
		LeakRate:  2, // 2 req/sec
		Clock:     clk,
	})

	lb.Allow(ctx, "u")
	lb.Allow(ctx, "u")
	// Full — denied.
	if res, _ := lb.Allow(ctx, "u"); res.Allowed {
		t.Fatal("should be full")
	}

	// Advance 1 second: 2 requests leak out, bucket empty again.
	clk.Advance(time.Second)
	res, err := lb.Allow(ctx, "u")
	if err != nil || !res.Allowed {
		t.Fatalf("expected allowed after leak: %v", err)
	}
}

func TestAllow_remaining(t *testing.T) {
	clk := newClock()
	lb, _ := leakybucket.New(leakybucket.Options{
		Capacity: 5,
		LeakRate: 1,
		Clock:    clk,
	})

	res, _ := lb.Allow(ctx, "u")
	if res.Remaining != 4 {
		t.Fatalf("expected Remaining=4, got %d", res.Remaining)
	}
}

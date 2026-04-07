package fixedwindow_test

import (
	"context"
	"testing"
	"time"

	"rate-limiter/fixedwindow"
	"rate-limiter/internal/clock"
)

var ctx = context.Background()

func newClock() *clock.Mock {
	// Start at the exact beginning of a minute for predictable windows.
	return clock.NewMock(time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC))
}

func TestNew_validation(t *testing.T) {
	tests := []struct {
		name string
		opts fixedwindow.Options
	}{
		{"zero limit", fixedwindow.Options{Limit: 0, WindowSize: time.Minute}},
		{"zero window", fixedwindow.Options{Limit: 10, WindowSize: 0}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := fixedwindow.New(tc.opts)
			if err == nil {
				t.Fatal("expected error")
			}
		})
	}
}

func TestAllow_withinLimit(t *testing.T) {
	clk := newClock()
	fw, _ := fixedwindow.New(fixedwindow.Options{
		Limit:      3,
		WindowSize: time.Minute,
		Clock:      clk,
	})

	for i := 0; i < 3; i++ {
		res, err := fw.Allow(ctx, "u")
		if err != nil || !res.Allowed {
			t.Fatalf("request %d should be allowed: %v", i+1, err)
		}
	}
	res, err := fw.Allow(ctx, "u")
	if err == nil || res.Allowed {
		t.Fatal("4th request should be denied")
	}
}

func TestAllow_resetsOnNewWindow(t *testing.T) {
	clk := newClock()
	fw, _ := fixedwindow.New(fixedwindow.Options{
		Limit:      2,
		WindowSize: time.Minute,
		Clock:      clk,
	})

	fw.Allow(ctx, "u")
	fw.Allow(ctx, "u")
	if res, _ := fw.Allow(ctx, "u"); res.Allowed {
		t.Fatal("should be denied in first window")
	}

	// Advance into the next window.
	clk.Advance(time.Minute)
	res, err := fw.Allow(ctx, "u")
	if err != nil || !res.Allowed {
		t.Fatalf("should be allowed in new window: %v", err)
	}
}

func TestAllow_remainingDecreases(t *testing.T) {
	clk := newClock()
	fw, _ := fixedwindow.New(fixedwindow.Options{
		Limit:      5,
		WindowSize: time.Minute,
		Clock:      clk,
	})

	res, _ := fw.Allow(ctx, "u")
	if res.Remaining != 4 {
		t.Fatalf("expected Remaining=4, got %d", res.Remaining)
	}
	res, _ = fw.Allow(ctx, "u")
	if res.Remaining != 3 {
		t.Fatalf("expected Remaining=3, got %d", res.Remaining)
	}
}

func TestAllowN(t *testing.T) {
	clk := newClock()
	fw, _ := fixedwindow.New(fixedwindow.Options{
		Limit:      5,
		WindowSize: time.Minute,
		Clock:      clk,
	})

	res, err := fw.AllowN(ctx, "u", 5)
	if err != nil || !res.Allowed {
		t.Fatal("AllowN(5) should succeed")
	}
	res, err = fw.AllowN(ctx, "u", 1)
	if err == nil || res.Allowed {
		t.Fatal("AllowN(1) should fail when limit reached")
	}
}

func TestAllow_independentKeys(t *testing.T) {
	clk := newClock()
	fw, _ := fixedwindow.New(fixedwindow.Options{
		Limit:      1,
		WindowSize: time.Minute,
		Clock:      clk,
	})

	fw.Allow(ctx, "a")
	res, err := fw.Allow(ctx, "b")
	if err != nil || !res.Allowed {
		t.Fatal("key 'b' should be independent")
	}
}

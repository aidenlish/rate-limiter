// Package clock provides a Clock interface that wraps the standard time
// package so that algorithm implementations can be tested deterministically
// without real sleeps or timer races.
package clock

import "time"

// Clock abstracts time-related operations.
type Clock interface {
	Now() time.Time
	Since(t time.Time) time.Duration
}

// Real is the production implementation backed by the standard library.
type Real struct{}

func (Real) Now() time.Time                  { return time.Now() }
func (Real) Since(t time.Time) time.Duration { return time.Since(t) }

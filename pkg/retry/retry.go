// Package retry implements retries with exponential backoff and full jitter.
//
// Jitter matters in a distributed system: if 1000 clients fail at the same
// moment and all retry after exactly 1s, they hit the recovering server at the
// same moment again (thundering herd). Random delays spread them out.
package retry

import (
	"context"
	"math/rand/v2"
	"time"
)

// Policy describes how often and how long to retry.
type Policy struct {
	Attempts int           // total attempts, including the first one
	Base     time.Duration // delay before the 2nd attempt (before jitter)
	Max      time.Duration // upper bound of one delay
}

// Backoff returns the delay before attempt n (n starts at 1 for the first retry):
// a random value in [0, min(Max, Base*2^(n-1))].
func (p Policy) Backoff(n int) time.Duration {
	d := p.Base << (n - 1)
	if d <= 0 || d > p.Max {
		d = p.Max
	}
	return time.Duration(rand.Int64N(int64(d) + 1))
}

// Do calls fn until it succeeds, the attempts are used up, fn returns a
// Permanent error, or ctx is cancelled. It returns the last error.
func Do(ctx context.Context, p Policy, fn func(attempt int) error) error {
	var err error
	for attempt := 1; attempt <= p.Attempts; attempt++ {
		if err = fn(attempt); err == nil {
			return nil
		}
		if perm, ok := err.(permanent); ok {
			return perm.err
		}
		if attempt == p.Attempts {
			break
		}
		if !Sleep(ctx, p.Backoff(attempt)) {
			return ctx.Err()
		}
	}
	return err
}

type permanent struct{ err error }

func (p permanent) Error() string { return p.err.Error() }

// Permanent marks an error that must not be retried (e.g. HTTP 400).
func Permanent(err error) error { return permanent{err} }

// Sleep waits d or until ctx is done; it returns false if ctx ended first.
func Sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

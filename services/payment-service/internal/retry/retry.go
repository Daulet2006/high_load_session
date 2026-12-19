// Package retry repeats a call with growing random delays.
package retry

import (
	"context"
	"math/rand/v2"
	"time"
)

type Policy struct {
	Attempts int           // includes the first one
	Base     time.Duration // first delay
	Max      time.Duration // longest delay
}

// Backoff is random, so many clients do not retry at the same moment.
func (p Policy) Backoff(n int) time.Duration {
	d := p.Base << (n - 1)
	if d <= 0 || d > p.Max {
		d = p.Max
	}
	return time.Duration(rand.Int64N(int64(d) + 1))
}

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

// Permanent marks an error that must not be retried.
func Permanent(err error) error { return permanent{err} }

// Sleep returns false if ctx ended first.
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

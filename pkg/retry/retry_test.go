package retry

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestBackoffIsBoundedAndJittered(t *testing.T) {
	p := Policy{Attempts: 10, Base: 10 * time.Millisecond, Max: 80 * time.Millisecond}
	for n := 1; n < 20; n++ {
		if d := p.Backoff(n); d < 0 || d > p.Max {
			t.Fatalf("attempt %d: delay %v out of [0,%v]", n, d, p.Max)
		}
	}
}

func TestStopsOnPermanentError(t *testing.T) {
	calls := 0
	err := Do(context.Background(), Policy{Attempts: 5, Base: time.Millisecond, Max: time.Millisecond}, func(int) error {
		calls++
		return Permanent(errors.New("bad request"))
	})
	if calls != 1 || err == nil {
		t.Fatalf("calls=%d err=%v", calls, err)
	}
}

func TestRetriesUntilSuccess(t *testing.T) {
	calls := 0
	err := Do(context.Background(), Policy{Attempts: 5, Base: time.Millisecond, Max: time.Millisecond}, func(int) error {
		calls++
		if calls < 3 {
			return errors.New("transient")
		}
		return nil
	})
	if err != nil || calls != 3 {
		t.Fatalf("calls=%d err=%v", calls, err)
	}
}

package breaker

import (
	"errors"
	"testing"
	"time"
)

func TestOpensAfterThresholdAndRecovers(t *testing.T) {
	b := New("t", 3, 50*time.Millisecond, nil)
	boom := errors.New("boom")
	for i := 0; i < 3; i++ {
		_ = b.Do(func() error { return boom })
	}
	if b.State() != Open {
		t.Fatalf("want OPEN, got %s", b.State())
	}
	called := false
	if err := b.Do(func() error { called = true; return nil }); !errors.Is(err, ErrOpen) || called {
		t.Fatal("open breaker must fail fast without calling")
	}
	time.Sleep(60 * time.Millisecond)
	if err := b.Do(func() error { return nil }); err != nil {
		t.Fatalf("half-open trial should pass: %v", err)
	}
	if b.State() != Closed {
		t.Fatalf("want CLOSED after successful trial, got %s", b.State())
	}
}

func TestFailedTrialReopens(t *testing.T) {
	b := New("t", 1, 10*time.Millisecond, nil)
	_ = b.Do(func() error { return errors.New("x") })
	time.Sleep(15 * time.Millisecond)
	_ = b.Do(func() error { return errors.New("still down") })
	if b.State() != Open {
		t.Fatalf("failed trial must reopen, got %s", b.State())
	}
}

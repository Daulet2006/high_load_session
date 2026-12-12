// Package breaker is a minimal circuit breaker.
//
//	CLOSED    --N consecutive failures-->  OPEN
//	OPEN      --cool-down elapsed------->  HALF_OPEN (one trial call allowed)
//	HALF_OPEN --trial succeeds---------->  CLOSED
//	HALF_OPEN --trial fails------------->  OPEN
//
// While OPEN, calls fail immediately with ErrOpen instead of waiting for a
// timeout from a service that is known to be down. This protects our own
// threads/goroutines and gives the failing service time to recover.
package breaker

import (
	"errors"
	"sync"
	"time"
)

// ErrOpen is returned without calling the function while the breaker is open.
var ErrOpen = errors.New("circuit breaker is open")

// State of the breaker.
type State string

const (
	Closed   State = "CLOSED"
	Open     State = "OPEN"
	HalfOpen State = "HALF_OPEN"
)

// Breaker is safe for concurrent use.
type Breaker struct {
	mu        sync.Mutex
	name      string
	threshold int
	coolDown  time.Duration
	state     State
	failures  int
	openedAt  time.Time
	trial     bool // a half-open trial call is in flight
	onChange  func(name string, from, to State)
}

// New creates a breaker that opens after threshold consecutive failures.
func New(name string, threshold int, coolDown time.Duration, onChange func(name string, from, to State)) *Breaker {
	return &Breaker{name: name, threshold: threshold, coolDown: coolDown, state: Closed, onChange: onChange}
}

// State returns the current state.
func (b *Breaker) State() State {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state
}

// Do runs fn through the breaker.
func (b *Breaker) Do(fn func() error) error {
	if err := b.before(); err != nil {
		return err
	}
	err := fn()
	b.after(err == nil)
	return err
}

func (b *Breaker) before() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch b.state {
	case Open:
		if time.Since(b.openedAt) < b.coolDown {
			return ErrOpen
		}
		b.set(HalfOpen)
		b.trial = true
		return nil
	case HalfOpen:
		if b.trial {
			return ErrOpen // only one trial at a time
		}
		b.trial = true
	}
	return nil
}

func (b *Breaker) after(ok bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if ok {
		b.failures = 0
		b.trial = false
		if b.state != Closed {
			b.set(Closed)
		}
		return
	}
	b.failures++
	if b.state == HalfOpen || b.failures >= b.threshold {
		b.trial = false
		b.openedAt = time.Now()
		if b.state != Open {
			b.set(Open)
		}
	}
}

func (b *Breaker) set(s State) {
	from := b.state
	b.state = s
	if b.onChange != nil {
		b.onChange(b.name, from, s)
	}
}

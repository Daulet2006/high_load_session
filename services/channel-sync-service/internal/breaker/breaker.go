// Package breaker is a circuit breaker: CLOSED -> OPEN after N failures -> HALF_OPEN trial -> CLOSED.
package breaker

import (
	"errors"
	"sync"
	"time"
)

var ErrOpen = errors.New("circuit breaker is open")

type State string

const (
	Closed   State = "CLOSED"
	Open     State = "OPEN"
	HalfOpen State = "HALF_OPEN"
)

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

func New(name string, threshold int, coolDown time.Duration, onChange func(name string, from, to State)) *Breaker {
	return &Breaker{name: name, threshold: threshold, coolDown: coolDown, state: Closed, onChange: onChange}
}

func (b *Breaker) State() State {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state
}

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

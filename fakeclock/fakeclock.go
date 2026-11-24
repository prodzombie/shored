// Package fakeclock provides a manually advanced clock for testing code that uses shored.
package fakeclock

import (
	"sync"
	"time"

	"github.com/prodzombie/shored"
)

// Clock is a clock whose time only changes when Advance is called.
// It is safe for concurrent use by multiple goroutines.
type Clock struct {
	mu     sync.Mutex
	now    time.Time
	timers []*timer

	// timerAdded wakes WaitForTimers callers whenever a timer is created.
	timerAdded *sync.Cond
}

type timer struct {
	clock    *Clock
	deadline time.Time
	ch       chan time.Time
}

func (t *timer) C() <-chan time.Time { return t.ch }

// Stop removes the timer from its clock, so no later Advance fires it.
func (t *timer) Stop() {
	c := t.clock
	c.mu.Lock()
	defer c.mu.Unlock()
	for i, pending := range c.timers {
		if pending == t {
			c.timers = append(c.timers[:i], c.timers[i+1:]...)
			return
		}
	}
}

// New returns a clock set to start.
func New(start time.Time) *Clock {
	c := &Clock{now: start}
	c.timerAdded = sync.NewCond(&c.mu)
	return c
}

// Pending returns how many timers are pending, that is created and neither
// fired nor stopped.
func (c *Clock) Pending() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.timers)
}

// WaitForTimers blocks until at least n timers are pending, that is created
// and neither fired nor stopped. Tests use it to advance the clock only after
// the code under test has started waiting on a timer.
func (c *Clock) WaitForTimers(n int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for len(c.timers) < n {
		c.timerAdded.Wait()
	}
}

// Now returns the clock's current time.
func (c *Clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// NewTimer returns a timer that fires once the clock has been advanced by d.
func (c *Clock) NewTimer(d time.Duration) shored.Timer {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := &timer{clock: c, deadline: c.now.Add(d), ch: make(chan time.Time, 1)}
	if d <= 0 {
		// Like time.NewTimer, a timer that is already due fires at once.
		t.ch <- c.now
		return t
	}
	c.timers = append(c.timers, t)
	c.timerAdded.Broadcast()
	return t
}

// Advance moves the clock forward by d and fires every timer whose deadline
// has been reached, including one exactly at the new time.
func (c *Clock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)

	pending := c.timers[:0]
	for _, t := range c.timers {
		if t.deadline.After(c.now) {
			pending = append(pending, t)
			continue
		}
		t.ch <- c.now
	}
	c.timers = pending
}

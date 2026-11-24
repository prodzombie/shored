// Package fakeclock provides a manually advanced clock for testing code that uses shored.
package fakeclock

import (
	"sync"
	"time"
)

// Clock is a clock whose time only changes when Advance is called.
// It is safe for concurrent use by multiple goroutines.
type Clock struct {
	mu  sync.Mutex
	now time.Time
}

// New returns a clock set to start.
func New(start time.Time) *Clock {
	return &Clock{now: start}
}

// Now returns the clock's current time.
func (c *Clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// Advance moves the clock forward by d.
func (c *Clock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

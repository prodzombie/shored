// Package fakeclock provides a manually advanced clock for testing code that uses shored.
package fakeclock

import "time"

// Clock is a clock whose time only changes when Advance is called.
type Clock struct {
	now time.Time
}

// New returns a clock set to start.
func New(start time.Time) *Clock {
	return &Clock{now: start}
}

// Now returns the clock's current time.
func (c *Clock) Now() time.Time {
	return c.now
}

// Advance moves the clock forward by d.
func (c *Clock) Advance(d time.Duration) {
	c.now = c.now.Add(d)
}

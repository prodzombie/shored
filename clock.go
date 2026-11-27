package shored

import "time"

// Clock tells the cache the current time and measures durations with timers.
type Clock interface {
	Now() time.Time

	// NewTimer returns a timer that fires once d has elapsed. Like
	// time.NewTimer, it fires at once when d is zero or negative: the cache
	// relies on this to expire negative timeouts and lifetimes.
	NewTimer(d time.Duration) Timer
}

// Timer delivers the time on its channel once its duration has elapsed,
// unless it is stopped first.
type Timer interface {
	C() <-chan time.Time
	Stop()
}

type realClock struct{}

func (realClock) Now() time.Time { return time.Now() }

func (realClock) NewTimer(d time.Duration) Timer { return realTimer{time.NewTimer(d)} }

// realTimer adapts time.Timer, whose channel is a field, to the Timer interface.
type realTimer struct{ t *time.Timer }

func (r realTimer) C() <-chan time.Time { return r.t.C }
func (r realTimer) Stop()               { r.t.Stop() }

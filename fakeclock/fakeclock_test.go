package fakeclock_test

import (
	"sync"
	"testing"
	"time"

	"github.com/prodzombie/shored"
	"github.com/prodzombie/shored/fakeclock"
)

func TestClockProvidesTimersThroughShoredInterface(t *testing.T) {
	var clock shored.Clock = fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))

	if timer := clock.NewTimer(time.Second); timer == nil {
		t.Fatalf("NewTimer through shored.Clock: got nil timer")
	}
}

func TestConcurrentNowAndAdvanceAreSafe(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	clock := fakeclock.New(start)

	var wg sync.WaitGroup
	for range 50 {
		wg.Add(2)
		go func() {
			defer wg.Done()
			clock.Advance(time.Second)
		}()
		go func() {
			defer wg.Done()
			_ = clock.Now()
		}()
	}
	wg.Wait()

	if got, want := clock.Now(), start.Add(50*time.Second); !got.Equal(want) {
		t.Fatalf("Now after 50 concurrent advances of 1s: got %v, want %v", got, want)
	}
}

func TestTimerFiresWhenClockReachesDeadline(t *testing.T) {
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	d := 100 * time.Millisecond
	timer := clock.NewTimer(d)

	clock.Advance(d)

	select {
	case fired := <-timer.C():
		if !fired.Equal(clock.Now()) {
			t.Fatalf("timer fired with %v, want the clock's time %v", fired, clock.Now())
		}
	default:
		t.Fatalf("timer did not fire after advancing exactly %v", d)
	}
}

func TestTimerWithoutPositiveDurationFiresAtOnce(t *testing.T) {
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))

	for _, d := range []time.Duration{0, -time.Nanosecond} {
		timer := clock.NewTimer(d)

		select {
		case fired := <-timer.C():
			if !fired.Equal(clock.Now()) {
				t.Errorf("timer of %v fired with %v, want the clock's time %v", d, fired, clock.Now())
			}
		default:
			t.Errorf("timer of %v did not fire at once", d)
		}
	}
	if got := clock.Pending(); got != 0 {
		t.Errorf("Pending after timers that fired at once: got %d, want 0", got)
	}
}

func TestTimerDoesNotFireBeforeDeadline(t *testing.T) {
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	d := 100 * time.Millisecond
	timer := clock.NewTimer(d)

	clock.Advance(d - time.Nanosecond)

	select {
	case fired := <-timer.C():
		t.Fatalf("timer fired at %v, 1ns before its %v deadline", fired, d)
	default:
	}
}

func TestWaitForTimersReturnsOnceTimersArePending(t *testing.T) {
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))

	done := make(chan struct{})
	go func() {
		clock.WaitForTimers(1)
		close(done)
	}()

	select {
	case <-done:
		t.Fatalf("WaitForTimers(1) returned before any timer existed")
	default:
	}

	clock.NewTimer(time.Second)

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatalf("WaitForTimers(1) did not return after a timer was created")
	}
}

func TestPendingCountsTimersNeitherFiredNorStopped(t *testing.T) {
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	d := time.Second

	stopped := clock.NewTimer(d)
	clock.NewTimer(d)
	if got := clock.Pending(); got != 2 {
		t.Fatalf("Pending after creating two timers: got %d, want 2", got)
	}

	stopped.Stop()
	if got := clock.Pending(); got != 1 {
		t.Fatalf("Pending after stopping one: got %d, want 1", got)
	}

	clock.Advance(d)
	if got := clock.Pending(); got != 0 {
		t.Fatalf("Pending after the other fired: got %d, want 0", got)
	}
}

func TestStoppedTimerDoesNotFire(t *testing.T) {
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	d := 100 * time.Millisecond
	timer := clock.NewTimer(d)

	timer.Stop()
	clock.Advance(d)

	select {
	case fired := <-timer.C():
		t.Fatalf("stopped timer fired at %v", fired)
	default:
	}
}

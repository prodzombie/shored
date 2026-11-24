package shored_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/prodzombie/shored"
	"github.com/prodzombie/shored/fakeclock"
)

// waitForTimers waits until n timers are pending on clock, failing the test
// instead of hanging if they never appear.
func waitForTimers(t *testing.T, clock *fakeclock.Clock, n int) {
	t.Helper()
	pending := make(chan struct{})
	go func() {
		clock.WaitForTimers(n)
		close(pending)
	}()
	receive(t, pending, "the caller to start its timer")
}

func TestHardTimeoutFailsWithErrFactoryTimeout(t *testing.T) {
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	hardTimeout := 100 * time.Millisecond
	release := make(chan struct{})
	defer close(release)

	caller := make(chan result, 1)
	go func() {
		v, err := c.GetOrSet(context.Background(), "answer", func(ctx context.Context) (int, error) {
			<-release
			return 42, nil
		}, shored.WithHardTimeout(hardTimeout))
		caller <- result{v, err}
	}()
	waitForTimers(t, clock, 1)

	clock.Advance(hardTimeout)
	r := receive(t, caller, "GetOrSet to return after the hard timeout")

	if !errors.Is(r.err, shored.ErrFactoryTimeout) {
		t.Fatalf("GetOrSet with a slow factory: got (%d, %v), want error %v", r.value, r.err, shored.ErrFactoryTimeout)
	}
}

func TestSoftTimeoutReturnsFailSafeFallback(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	duration := time.Minute
	softTimeout := 100 * time.Millisecond
	failSafe := shored.WithFailSafe(time.Hour, 30*time.Second)
	release := make(chan struct{})
	defer close(release)

	if err := c.Set(ctx, "answer", 42, shored.WithDuration(duration), failSafe); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(duration + time.Nanosecond)

	caller := make(chan result, 1)
	go func() {
		v, err := c.GetOrSet(ctx, "answer", func(ctx context.Context) (int, error) {
			<-release
			return 7, nil
		}, failSafe, shored.WithSoftTimeout(softTimeout))
		caller <- result{v, err}
	}()
	waitForTimers(t, clock, 1)

	clock.Advance(softTimeout)
	r := receive(t, caller, "GetOrSet to return after the soft timeout")

	if r.err != nil || r.value != 42 {
		t.Fatalf("GetOrSet past the soft timeout: got (%d, %v), want stale (42, nil)", r.value, r.err)
	}
}

func TestSoftTimeoutFallbackIsReusedByLaterCallers(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	duration := time.Minute
	softTimeout := 100 * time.Millisecond
	failSafe := shored.WithFailSafe(time.Hour, 30*time.Second)
	release := make(chan struct{})
	defer close(release)

	if err := c.Set(ctx, "answer", 42, shored.WithDuration(duration), failSafe); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(duration + time.Nanosecond)

	first := make(chan result, 1)
	go func() {
		v, err := c.GetOrSet(ctx, "answer", func(ctx context.Context) (int, error) {
			<-release
			return 7, nil
		}, failSafe, shored.WithSoftTimeout(softTimeout))
		first <- result{v, err}
	}()
	waitForTimers(t, clock, 1)
	clock.Advance(softTimeout)
	if r := receive(t, first, "GetOrSet to return after the soft timeout"); r.err != nil || r.value != 42 {
		t.Fatalf("GetOrSet past the soft timeout: got (%d, %v), want stale (42, nil)", r.value, r.err)
	}

	second := make(chan result, 1)
	go func() {
		v, err := c.GetOrSet(ctx, "answer", func(ctx context.Context) (int, error) {
			t.Error("second factory called while the fallback should be reused")
			return 0, nil
		}, failSafe)
		second <- result{v, err}
	}()
	if r := receive(t, second, "the second GetOrSet to reuse the fallback"); r.err != nil || r.value != 42 {
		t.Fatalf("second GetOrSet while the factory runs: got (%d, %v), want stale (42, nil)", r.value, r.err)
	}
}

func TestTimersAreStoppedWhenFactoryAnswersFirst(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	duration := time.Minute
	failSafe := shored.WithFailSafe(time.Hour, 30*time.Second)

	if err := c.Set(ctx, "answer", 42, shored.WithDuration(duration), failSafe); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(duration + time.Nanosecond)

	v, err := c.GetOrSet(ctx, "answer", func(ctx context.Context) (int, error) {
		return 7, nil
	}, failSafe, shored.WithSoftTimeout(100*time.Millisecond), shored.WithHardTimeout(time.Second))
	if err != nil || v != 7 {
		t.Fatalf("GetOrSet with a fast factory: got (%d, %v), want (7, nil)", v, err)
	}

	if got := clock.Pending(); got != 0 {
		t.Fatalf("pending timers after GetOrSet returned: got %d, want 0", got)
	}
}

func TestJoiningCallerUsesItsOwnTimeout(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	hardTimeout := 100 * time.Millisecond
	started := make(chan struct{})
	release := make(chan struct{})

	first := make(chan result, 1)
	go func() {
		v, err := c.GetOrSet(ctx, "answer", func(ctx context.Context) (int, error) {
			close(started)
			<-release
			return 42, nil
		})
		first <- result{v, err}
	}()
	receive(t, started, "the first factory to start")

	joiner := make(chan result, 1)
	go func() {
		v, err := c.GetOrSet(ctx, "answer", func(ctx context.Context) (int, error) {
			t.Error("joiner's factory called while a run is in progress")
			return 0, nil
		}, shored.WithHardTimeout(hardTimeout))
		joiner <- result{v, err}
	}()
	waitForTimers(t, clock, 1)

	clock.Advance(hardTimeout)
	if r := receive(t, joiner, "the joiner to time out"); !errors.Is(r.err, shored.ErrFactoryTimeout) {
		t.Fatalf("joiner past its hard timeout: got (%d, %v), want error %v", r.value, r.err, shored.ErrFactoryTimeout)
	}

	close(release)
	if r := receive(t, first, "the first caller to get the factory's value"); r.err != nil || r.value != 42 {
		t.Fatalf("first caller without a timeout: got (%d, %v), want (42, nil)", r.value, r.err)
	}
}

func TestSoftTimeoutIsIgnoredWithoutFallback(t *testing.T) {
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	softTimeout := 100 * time.Millisecond
	release := make(chan struct{})

	caller := make(chan result, 1)
	go func() {
		v, err := c.GetOrSet(context.Background(), "answer", func(ctx context.Context) (int, error) {
			<-release
			return 7, nil
		}, shored.WithFailSafe(time.Hour, 30*time.Second), shored.WithSoftTimeout(softTimeout), shored.WithHardTimeout(10*softTimeout))
		caller <- result{v, err}
	}()
	waitForTimers(t, clock, 1)

	clock.Advance(softTimeout)
	close(release)
	r := receive(t, caller, "GetOrSet to return the factory's value")

	if r.err != nil || r.value != 7 {
		t.Fatalf("GetOrSet past the soft timeout without a fallback: got (%d, %v), want the factory's (7, nil)", r.value, r.err)
	}
}

func TestHardTimeoutReturnsFailSafeFallback(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	duration := time.Minute
	hardTimeout := 100 * time.Millisecond
	failSafe := shored.WithFailSafe(time.Hour, 30*time.Second)
	release := make(chan struct{})
	defer close(release)

	if err := c.Set(ctx, "answer", 42, shored.WithDuration(duration), failSafe); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(duration + time.Nanosecond)

	caller := make(chan result, 1)
	go func() {
		v, err := c.GetOrSet(ctx, "answer", func(ctx context.Context) (int, error) {
			<-release
			return 7, nil
		}, failSafe, shored.WithHardTimeout(hardTimeout))
		caller <- result{v, err}
	}()
	waitForTimers(t, clock, 1)

	clock.Advance(hardTimeout)
	r := receive(t, caller, "GetOrSet to return after the hard timeout")

	if r.err != nil || r.value != 42 {
		t.Fatalf("GetOrSet past the hard timeout with a fallback: got (%d, %v), want stale (42, nil)", r.value, r.err)
	}
}

func TestFactoryFinishingAfterHardTimeoutIsCached(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	hardTimeout := 100 * time.Millisecond
	release := make(chan struct{})

	caller := make(chan result, 1)
	go func() {
		v, err := c.GetOrSet(ctx, "answer", func(ctx context.Context) (int, error) {
			<-release
			return 42, nil
		}, shored.WithHardTimeout(hardTimeout))
		caller <- result{v, err}
	}()
	waitForTimers(t, clock, 1)
	clock.Advance(hardTimeout)
	if r := receive(t, caller, "GetOrSet to return after the hard timeout"); !errors.Is(r.err, shored.ErrFactoryTimeout) {
		t.Fatalf("GetOrSet with a slow factory: got (%d, %v), want error %v", r.value, r.err, shored.ErrFactoryTimeout)
	}

	close(release)
	v, err := c.GetOrSet(ctx, "answer", func(ctx context.Context) (int, error) {
		t.Error("follow-up factory called: the timed-out factory's value was not cached")
		return 0, nil
	})
	if err != nil || v != 42 {
		t.Fatalf("follow-up GetOrSet: got (%d, %v), want (42, nil)", v, err)
	}
}

package shored_test

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prodzombie/shored"
	"github.com/prodzombie/shored/fakeclock"
)

func TestGetOrSetReturnsFactoryValueOnMiss(t *testing.T) {
	c := shored.New[int]()

	v, err := c.GetOrSet(context.Background(), "answer", func(ctx context.Context) (int, error) {
		return 42, nil
	})

	if err != nil {
		t.Fatalf("GetOrSet: unexpected error: %v", err)
	}
	if v != 42 {
		t.Fatalf("GetOrSet: got %d, want 42", v)
	}
}

func TestGetOrSetReturnsFactoryErrorAndCachesNothing(t *testing.T) {
	ctx := context.Background()
	c := shored.New[int]()
	errFactory := errors.New("database down")

	v, err := c.GetOrSet(ctx, "answer", func(ctx context.Context) (int, error) {
		return 7, errFactory
	})

	if !errors.Is(err, errFactory) {
		t.Fatalf("GetOrSet: got error %v, want %v", err, errFactory)
	}
	if v != 0 {
		t.Fatalf("GetOrSet: got value %d alongside an error, want the zero value", v)
	}
	if v, ok, _ := c.Get(ctx, "answer"); ok {
		t.Fatalf("Get after failed GetOrSet: got hit with value %d, want miss", v)
	}
}

func TestGetOrSetStoresFactoryValue(t *testing.T) {
	ctx := context.Background()
	c := shored.New[int]()

	if _, err := c.GetOrSet(ctx, "answer", func(ctx context.Context) (int, error) {
		return 42, nil
	}); err != nil {
		t.Fatalf("GetOrSet: unexpected error: %v", err)
	}

	v, ok, _ := c.Get(ctx, "answer")
	if !ok || v != 42 {
		t.Fatalf("Get after GetOrSet: got (%d, %t), want (42, true)", v, ok)
	}
}

func TestTTLGivenToGetOrSetAppliesToStoredValue(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	ttl := 5 * time.Minute

	if _, err := c.GetOrSet(ctx, "answer", func(ctx context.Context) (int, error) {
		return 42, nil
	}, shored.WithTTL(ttl)); err != nil {
		t.Fatalf("GetOrSet: unexpected error: %v", err)
	}

	clock.Advance(ttl)
	if _, ok, _ := c.Get(ctx, "answer"); !ok {
		t.Fatalf("Get at exactly %v: got miss, want hit", ttl)
	}

	clock.Advance(time.Nanosecond)
	if v, ok, _ := c.Get(ctx, "answer"); ok {
		t.Fatalf("Get after %v: got hit with value %d, want miss", ttl, v)
	}
}

func TestGetOrSetReturnsCachedValueWithoutCallingFactory(t *testing.T) {
	ctx := context.Background()
	c := shored.New[int]()

	if err := c.Set(ctx, "answer", 42); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}

	v, err := c.GetOrSet(ctx, "answer", func(ctx context.Context) (int, error) {
		t.Error("factory called on a hit")
		return 0, nil
	})

	if err != nil {
		t.Fatalf("GetOrSet: unexpected error: %v", err)
	}
	if v != 42 {
		t.Fatalf("GetOrSet: got %d, want 42", v)
	}
}

func TestConcurrentMissesShareOneFactoryRun(t *testing.T) {
	ctx := context.Background()
	c := shored.New[int]()
	joined := make(chan struct{}, 1)
	shored.OnJoin(c, func() { joined <- struct{}{} })

	var calls atomic.Int32
	started := make(chan struct{})
	release := make(chan struct{})

	first := getOrSetAsync(ctx, c, "answer", func(ctx context.Context) (int, error) {
		calls.Add(1)
		close(started)
		<-release
		return 42, nil
	})
	receive(t, started, "the first factory to start")

	second := getOrSetAsync(ctx, c, "answer", func(ctx context.Context) (int, error) {
		calls.Add(1)
		return 0, nil
	})
	receive(t, joined, "the second caller to join the running factory")
	close(release)

	for _, r := range []result{receive(t, first, "the first result"), receive(t, second, "the second result")} {
		if r.err != nil || r.value != 42 {
			t.Errorf("GetOrSet: got (%d, %v), want (42, nil)", r.value, r.err)
		}
	}
	if n := calls.Load(); n != 1 {
		t.Errorf("factory calls: got %d, want 1", n)
	}
}

func TestPanickingFactoryReturnsErrorAndNextCallRetries(t *testing.T) {
	ctx := context.Background()
	c := shored.New[int]()

	_, err := c.GetOrSet(ctx, "answer", func(ctx context.Context) (int, error) {
		panic("boom")
	})
	if err == nil || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("GetOrSet with panicking factory: got error %v, want one mentioning %q", err, "boom")
	}

	v, err := c.GetOrSet(ctx, "answer", func(ctx context.Context) (int, error) {
		return 42, nil
	})
	if err != nil || v != 42 {
		t.Fatalf("GetOrSet after panic: got (%d, %v), want (42, nil)", v, err)
	}
}

func TestFactoryExitingWithoutReturningIsAFailure(t *testing.T) {
	ctx := context.Background()
	c := shored.New[int]()

	v, err := c.GetOrSet(ctx, "answer", func(ctx context.Context) (int, error) {
		runtime.Goexit()
		return 7, nil
	})
	if err == nil {
		t.Fatalf("GetOrSet with a factory that called Goexit: got (%d, nil), want an error", v)
	}

	v, err = c.GetOrSet(ctx, "answer", func(ctx context.Context) (int, error) {
		return 42, nil
	})
	if err != nil || v != 42 {
		t.Fatalf("GetOrSet after Goexit: got (%d, %v), want (42, nil)", v, err)
	}
}

type traceIDKey struct{}

func TestFactoryContextKeepsCallerValuesButNotCancellation(t *testing.T) {
	c := shored.New[int]()
	ctx, cancel := context.WithCancel(context.WithValue(context.Background(), traceIDKey{}, "trace-1"))
	defer cancel()

	type observation struct {
		err     error
		traceID any
	}
	started := make(chan struct{})
	release := make(chan struct{})
	observed := make(chan observation, 1)

	caller := getOrSetAsync(ctx, c, "answer", func(ctx context.Context) (int, error) {
		close(started)
		<-release
		observed <- observation{err: ctx.Err(), traceID: ctx.Value(traceIDKey{})}
		return 42, nil
	})
	receive(t, started, "the factory to start")

	cancel()
	receive(t, caller, "the cancelled caller to return")
	close(release)

	o := receive(t, observed, "the factory to report its context")
	if o.err != nil {
		t.Errorf("factory context: got error %v after the caller was cancelled, want nil", o.err)
	}
	if o.traceID != "trace-1" {
		t.Errorf("factory context value: got %v, want %q", o.traceID, "trace-1")
	}
}

func TestCancelledCallerReturnsWhileFactoryFinishesAndCaches(t *testing.T) {
	c := shored.New[int]()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	g := newGate()

	caller := getOrSetAsync(ctx, c, "answer", g.factory(42, nil))
	receive(t, g.started, "the factory to start")

	cancel()
	r := receive(t, caller, "the cancelled caller to return")
	if !errors.Is(r.err, context.Canceled) {
		t.Fatalf("GetOrSet after cancel: got error %v, want %v", r.err, context.Canceled)
	}

	close(g.release)
	v, err := c.GetOrSet(context.Background(), "answer", func(ctx context.Context) (int, error) {
		t.Error("follow-up factory called: the abandoned run's value was not cached")
		return 0, nil
	})
	if err != nil || v != 42 {
		t.Fatalf("follow-up GetOrSet: got (%d, %v), want (42, nil)", v, err)
	}
}

func TestStaleIfErrorServesStaleValueWhenFactoryFails(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	ttl := time.Minute
	staleIfError := shored.WithStaleIfError(time.Hour, 30*time.Second)

	if err := c.Set(ctx, "answer", 42, shored.WithTTL(ttl), staleIfError); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(ttl + time.Nanosecond)

	v, err := c.GetOrSet(ctx, "answer", failingFactory, staleIfError)

	if err != nil || v != 42 {
		t.Fatalf("GetOrSet with failing factory: got (%d, %v), want stale (42, nil)", v, err)
	}
}

func TestExpiredValueIsAStaleFallback(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	staleIfError := shored.WithStaleIfError(time.Hour, 30*time.Second)

	if err := c.Set(ctx, "answer", 42, staleIfError); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	if err := c.Expire(ctx, "answer"); err != nil {
		t.Fatalf("Expire: unexpected error: %v", err)
	}

	called := false
	v, err := c.GetOrSet(ctx, "answer", func(ctx context.Context) (int, error) {
		called = true
		return 0, errDatabaseDown
	}, staleIfError)

	if !called {
		t.Errorf("factory not called after Expire, want the value treated as expired")
	}
	if err != nil || v != 42 {
		t.Fatalf("GetOrSet after Expire with failing factory: got (%d, %v), want stale (42, nil)", v, err)
	}
}

func TestExpiredValueStoredWithoutStaleIfErrorIsNotAFallback(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))

	if err := c.Set(ctx, "answer", 42); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	if err := c.Expire(ctx, "answer"); err != nil {
		t.Fatalf("Expire: unexpected error: %v", err)
	}

	v, err := c.GetOrSet(ctx, "answer", failingFactory, shored.WithStaleIfError(time.Hour, 30*time.Second))

	if !errors.Is(err, errDatabaseDown) {
		t.Fatalf("GetOrSet after expiring a value stored without stale-if-error: got (%d, %v), want error %v", v, err, errDatabaseDown)
	}
}

func TestStaleFallbackIsReusedForRetryAfter(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	ttl := time.Minute
	retryAfter := 30 * time.Second
	staleIfError := shored.WithStaleIfError(time.Hour, retryAfter)

	if err := c.Set(ctx, "answer", 42, shored.WithTTL(ttl), staleIfError); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(ttl + time.Nanosecond)
	if v, err := c.GetOrSet(ctx, "answer", failingFactory, staleIfError); err != nil || v != 42 {
		t.Fatalf("GetOrSet falling back to the stale value: got (%d, %v), want stale (42, nil)", v, err)
	}

	clock.Advance(retryAfter)
	v, err := c.GetOrSet(ctx, "answer", func(ctx context.Context) (int, error) {
		t.Errorf("factory called %v after falling back, want the fallback reused", retryAfter)
		return 0, nil
	}, staleIfError)
	if err != nil || v != 42 {
		t.Fatalf("GetOrSet within the retry-after window: got (%d, %v), want (42, nil)", v, err)
	}

	clock.Advance(time.Nanosecond)
	v, err = c.GetOrSet(ctx, "answer", func(ctx context.Context) (int, error) {
		return 7, nil
	}, staleIfError)
	if err != nil || v != 7 {
		t.Fatalf("GetOrSet after the retry-after window: got (%d, %v), want fresh (7, nil)", v, err)
	}
}

func TestStaleFallbackDoesNotExtendMaxAge(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	ttl := time.Minute
	maxAge := time.Hour
	staleIfError := shored.WithStaleIfError(maxAge, 30*time.Second)

	if err := c.Set(ctx, "answer", 42, shored.WithTTL(ttl), staleIfError); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(ttl + time.Nanosecond)
	if v, err := c.GetOrSet(ctx, "answer", failingFactory, staleIfError); err != nil || v != 42 {
		t.Fatalf("GetOrSet falling back to the stale value: got (%d, %v), want stale (42, nil)", v, err)
	}

	clock.Advance(maxAge - ttl)
	v, err := c.GetOrSet(ctx, "answer", failingFactory, staleIfError)

	if !errors.Is(err, errDatabaseDown) {
		t.Fatalf("GetOrSet past the original max age: got (%d, %v), want error %v", v, err, errDatabaseDown)
	}
}

func TestRetryAfterWindowEndsWithMaxAge(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	maxAge := time.Hour
	staleIfError := shored.WithStaleIfError(maxAge, 30*time.Second)

	if err := c.Set(ctx, "answer", 42, shored.WithTTL(time.Minute), staleIfError); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(maxAge - 10*time.Second)
	if v, err := c.GetOrSet(ctx, "answer", failingFactory, staleIfError); err != nil || v != 42 {
		t.Fatalf("GetOrSet falling back to the stale value: got (%d, %v), want stale (42, nil)", v, err)
	}

	clock.Advance(10*time.Second + time.Nanosecond)
	if v, ok, _ := c.Get(ctx, "answer"); ok {
		t.Fatalf("Get past the max age inside the retry-after window: got hit with value %d, want miss", v)
	}
}

func TestValueIsNotAFallbackAfterMaxAge(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	maxAge := time.Hour
	staleIfError := shored.WithStaleIfError(maxAge, 30*time.Second)

	if err := c.Set(ctx, "answer", 42, shored.WithTTL(time.Minute), staleIfError); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(maxAge + time.Nanosecond)

	v, err := c.GetOrSet(ctx, "answer", failingFactory, staleIfError)

	if !errors.Is(err, errDatabaseDown) {
		t.Fatalf("GetOrSet after max age: got (%d, %v), want error %v", v, err, errDatabaseDown)
	}
}

func TestValueStoredWithoutStaleIfErrorIsNotAFallback(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	ttl := time.Minute

	if err := c.Set(ctx, "answer", 42, shored.WithTTL(ttl)); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(ttl + time.Nanosecond)

	v, err := c.GetOrSet(ctx, "answer", failingFactory, shored.WithStaleIfError(time.Hour, 30*time.Second))

	if !errors.Is(err, errDatabaseDown) {
		t.Fatalf("GetOrSet with stale-if-error on a value stored without it: got (%d, %v), want error %v", v, err, errDatabaseDown)
	}
}

func TestWithoutStaleIfErrorOnCallFactoryErrorIsReturned(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	ttl := time.Minute

	if err := c.Set(ctx, "answer", 42, shored.WithTTL(ttl), shored.WithStaleIfError(time.Hour, 30*time.Second)); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(ttl + time.Nanosecond)

	v, err := c.GetOrSet(ctx, "answer", failingFactory)

	if !errors.Is(err, errDatabaseDown) {
		t.Fatalf("GetOrSet without stale-if-error: got (%d, %v), want error %v", v, err, errDatabaseDown)
	}
}

func TestHardTimeoutFailsWithErrFactoryTimeout(t *testing.T) {
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	hardTimeout := 100 * time.Millisecond
	g := newGate()
	defer close(g.release)

	caller := getOrSetAsync(context.Background(), c, "answer", g.factory(42, nil), shored.WithHardTimeout(hardTimeout))
	waitForTimers(t, clock, 2)

	clock.Advance(hardTimeout)
	r := receive(t, caller, "GetOrSet to return after the hard timeout")

	if !errors.Is(r.err, shored.ErrFactoryTimeout) {
		t.Fatalf("GetOrSet with a slow factory: got (%d, %v), want error %v", r.value, r.err, shored.ErrFactoryTimeout)
	}
}

func TestFallbackAfterReturnsStaleFallback(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	ttl := time.Minute
	fallbackAfter := 100 * time.Millisecond
	staleIfError := shored.WithStaleIfError(time.Hour, 30*time.Second)
	g := newGate()
	defer close(g.release)

	if err := c.Set(ctx, "answer", 42, shored.WithTTL(ttl), staleIfError); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(ttl + time.Nanosecond)

	caller := getOrSetAsync(ctx, c, "answer", g.factory(7, nil), staleIfError, shored.WithFallbackAfter(fallbackAfter))
	waitForTimers(t, clock, 2)

	clock.Advance(fallbackAfter)
	r := receive(t, caller, "GetOrSet to return after the fallback delay")

	if r.err != nil || r.value != 42 {
		t.Fatalf("GetOrSet past the fallback delay: got (%d, %v), want stale (42, nil)", r.value, r.err)
	}
}

func TestFallbackAfterFallbackIsReusedByLaterCallers(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	ttl := time.Minute
	fallbackAfter := 100 * time.Millisecond
	staleIfError := shored.WithStaleIfError(time.Hour, 30*time.Second)
	g := newGate()
	defer close(g.release)

	if err := c.Set(ctx, "answer", 42, shored.WithTTL(ttl), staleIfError); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(ttl + time.Nanosecond)

	first := getOrSetAsync(ctx, c, "answer", g.factory(7, nil), staleIfError, shored.WithFallbackAfter(fallbackAfter))
	waitForTimers(t, clock, 2)
	clock.Advance(fallbackAfter)
	if r := receive(t, first, "GetOrSet to return after the fallback delay"); r.err != nil || r.value != 42 {
		t.Fatalf("GetOrSet past the fallback delay: got (%d, %v), want stale (42, nil)", r.value, r.err)
	}

	second := getOrSetAsync(ctx, c, "answer", func(ctx context.Context) (int, error) {
		t.Error("second factory called while the fallback should be reused")
		return 0, nil
	}, staleIfError)
	if r := receive(t, second, "the second GetOrSet to reuse the fallback"); r.err != nil || r.value != 42 {
		t.Fatalf("second GetOrSet while the factory runs: got (%d, %v), want stale (42, nil)", r.value, r.err)
	}
}

func TestTimersAreStoppedWhenFactoryAnswersFirst(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	ttl := time.Minute
	staleIfError := shored.WithStaleIfError(time.Hour, 30*time.Second)

	if err := c.Set(ctx, "answer", 42, shored.WithTTL(ttl), staleIfError); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(ttl + time.Nanosecond)

	v, err := c.GetOrSet(ctx, "answer", func(ctx context.Context) (int, error) {
		return 7, nil
	}, staleIfError, shored.WithFallbackAfter(100*time.Millisecond), shored.WithHardTimeout(time.Second))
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
	g := newGate()

	first := getOrSetAsync(ctx, c, "answer", g.factory(42, nil))
	receive(t, g.started, "the first factory to start")

	joiner := getOrSetAsync(ctx, c, "answer", func(ctx context.Context) (int, error) {
		t.Error("joiner's factory called while a run is in progress")
		return 0, nil
	}, shored.WithHardTimeout(hardTimeout))
	waitForTimers(t, clock, 2)

	clock.Advance(hardTimeout)
	if r := receive(t, joiner, "the joiner to time out"); !errors.Is(r.err, shored.ErrFactoryTimeout) {
		t.Fatalf("joiner past its hard timeout: got (%d, %v), want error %v", r.value, r.err, shored.ErrFactoryTimeout)
	}

	close(g.release)
	if r := receive(t, first, "the first caller to get the factory's value"); r.err != nil || r.value != 42 {
		t.Fatalf("first caller without a timeout: got (%d, %v), want (42, nil)", r.value, r.err)
	}
}

func TestFallbackAfterIsIgnoredWithoutFallback(t *testing.T) {
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	fallbackAfter := 100 * time.Millisecond
	g := newGate()

	caller := getOrSetAsync(context.Background(), c, "answer", g.factory(7, nil), shored.WithStaleIfError(time.Hour, 30*time.Second), shored.WithFallbackAfter(fallbackAfter), shored.WithHardTimeout(10*fallbackAfter))
	waitForTimers(t, clock, 2)

	clock.Advance(fallbackAfter)
	close(g.release)
	r := receive(t, caller, "GetOrSet to return the factory's value")

	if r.err != nil || r.value != 7 {
		t.Fatalf("GetOrSet past the fallback delay without a fallback: got (%d, %v), want the factory's (7, nil)", r.value, r.err)
	}
}

func TestHardTimeoutReturnsStaleFallback(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	ttl := time.Minute
	hardTimeout := 100 * time.Millisecond
	staleIfError := shored.WithStaleIfError(time.Hour, 30*time.Second)
	g := newGate()
	defer close(g.release)

	if err := c.Set(ctx, "answer", 42, shored.WithTTL(ttl), staleIfError); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(ttl + time.Nanosecond)

	caller := getOrSetAsync(ctx, c, "answer", g.factory(7, nil), staleIfError, shored.WithHardTimeout(hardTimeout))
	waitForTimers(t, clock, 2)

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
	g := newGate()

	caller := getOrSetAsync(ctx, c, "answer", g.factory(42, nil), shored.WithHardTimeout(hardTimeout))
	waitForTimers(t, clock, 2)
	clock.Advance(hardTimeout)
	if r := receive(t, caller, "GetOrSet to return after the hard timeout"); !errors.Is(r.err, shored.ErrFactoryTimeout) {
		t.Fatalf("GetOrSet with a slow factory: got (%d, %v), want error %v", r.value, r.err, shored.ErrFactoryTimeout)
	}

	close(g.release)
	v, err := c.GetOrSet(ctx, "answer", func(ctx context.Context) (int, error) {
		t.Error("follow-up factory called: the timed-out factory's value was not cached")
		return 0, nil
	})
	if err != nil || v != 42 {
		t.Fatalf("follow-up GetOrSet: got (%d, %v), want (42, nil)", v, err)
	}
}

func TestSetDuringRunIsNotOverwritten(t *testing.T) {
	ctx := context.Background()
	c := shored.New[int]()
	g := newGate()

	caller := getOrSetAsync(ctx, c, "answer", g.factory(7, nil))
	receive(t, g.started, "the factory to start")

	if err := c.Set(ctx, "answer", 99); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	close(g.release)

	if r := receive(t, caller, "the caller to get the run's result"); r.err != nil || r.value != 7 {
		t.Fatalf("GetOrSet waiting on the run: got (%d, %v), want the run's (7, nil)", r.value, r.err)
	}
	if v, ok, _ := c.Get(ctx, "answer"); !ok || v != 99 {
		t.Fatalf("Get after the run finished: got (%d, %t), want the newer (99, true)", v, ok)
	}
}

func TestDeleteDuringRunIsNotUndone(t *testing.T) {
	ctx := context.Background()
	c := shored.New[int]()
	g := newGate()

	caller := getOrSetAsync(ctx, c, "answer", g.factory(7, nil))
	receive(t, g.started, "the factory to start")

	if err := c.Delete(ctx, "answer"); err != nil {
		t.Fatalf("Delete: unexpected error: %v", err)
	}
	close(g.release)

	if r := receive(t, caller, "the caller to get the run's result"); r.err != nil || r.value != 7 {
		t.Fatalf("GetOrSet waiting on the run: got (%d, %v), want the run's (7, nil)", r.value, r.err)
	}
	if v, ok, _ := c.Get(ctx, "answer"); ok {
		t.Fatalf("Get after the run finished: got hit with value %d, want miss", v)
	}
}

func TestExpireDuringRunIsNotUndone(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	ttl := time.Minute
	g := newGate()

	if err := c.Set(ctx, "answer", 42, shored.WithTTL(ttl)); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(ttl + time.Nanosecond)

	caller := getOrSetAsync(ctx, c, "answer", g.factory(7, nil))
	receive(t, g.started, "the factory to start")

	if err := c.Expire(ctx, "answer"); err != nil {
		t.Fatalf("Expire: unexpected error: %v", err)
	}
	close(g.release)

	if r := receive(t, caller, "the caller to get the run's result"); r.err != nil || r.value != 7 {
		t.Fatalf("GetOrSet waiting on the run: got (%d, %v), want the run's (7, nil)", r.value, r.err)
	}
	if v, ok, _ := c.Get(ctx, "answer"); ok {
		t.Fatalf("Get after the run finished: got hit with value %d, want miss", v)
	}
}

func TestSetDuringRunIsNotOverwrittenByFallbackAfterFallback(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	ttl := time.Minute
	fallbackAfter := 100 * time.Millisecond
	staleIfError := shored.WithStaleIfError(time.Hour, 30*time.Second)
	g := newGate()
	defer close(g.release)

	if err := c.Set(ctx, "answer", 42, shored.WithTTL(ttl), staleIfError); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(ttl + time.Nanosecond)

	caller := getOrSetAsync(ctx, c, "answer", g.factory(7, nil), staleIfError, shored.WithFallbackAfter(fallbackAfter))
	waitForTimers(t, clock, 2)

	if err := c.Set(ctx, "answer", 99); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(fallbackAfter)

	if r := receive(t, caller, "GetOrSet to return after the fallback delay"); r.err != nil || r.value != 42 {
		t.Fatalf("GetOrSet past the fallback delay: got (%d, %v), want its fallback (42, nil)", r.value, r.err)
	}
	if v, ok, _ := c.Get(ctx, "answer"); !ok || v != 99 {
		t.Fatalf("Get after the fallback delay: got (%d, %t), want the newer (99, true)", v, ok)
	}
}

func TestJoinerWithoutStaleIfErrorGetsFactoryError(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	joined := make(chan struct{}, 1)
	shored.OnJoin(c, func() { joined <- struct{}{} })
	ttl := time.Minute
	staleIfError := shored.WithStaleIfError(time.Hour, 30*time.Second)

	if err := c.Set(ctx, "answer", 42, shored.WithTTL(ttl), staleIfError); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(ttl + time.Nanosecond)

	g := newGate()
	starter := getOrSetAsync(ctx, c, "answer", g.factory(0, errDatabaseDown), staleIfError)
	receive(t, g.started, "the starter's factory to start")

	joiner := getOrSetAsync(ctx, c, "answer", failingFactory)
	receive(t, joined, "the joiner to attach to the run")
	close(g.release)

	if r := receive(t, starter, "the starter's result"); r.err != nil || r.value != 42 {
		t.Fatalf("starter with stale-if-error: got (%d, %v), want stale (42, nil)", r.value, r.err)
	}
	if r := receive(t, joiner, "the joiner's result"); !errors.Is(r.err, errDatabaseDown) {
		t.Fatalf("joiner without stale-if-error: got (%d, %v), want error %v", r.value, r.err, errDatabaseDown)
	}
}

func TestJoinerWithStaleIfErrorGetsFallback(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	joined := make(chan struct{}, 1)
	shored.OnJoin(c, func() { joined <- struct{}{} })
	ttl := time.Minute
	staleIfError := shored.WithStaleIfError(time.Hour, 30*time.Second)
	g := newGate()

	err := c.Set(ctx, "answer", 42, shored.WithTTL(ttl), staleIfError)
	if err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(ttl + time.Nanosecond)

	starter := getOrSetAsync(ctx, c, "answer", g.factory(0, errDatabaseDown))
	receive(t, g.started, "the starter's factory to start")

	joiner := getOrSetAsync(ctx, c, "answer", failingFactory, staleIfError)
	receive(t, joined, "the joiner to attach to the run")
	close(g.release)

	if r := receive(t, starter, "the starter's result"); !errors.Is(r.err, errDatabaseDown) {
		t.Fatalf("starter without stale-if-error: got (%d, %v), want error %v", r.value, r.err, errDatabaseDown)
	}
	if r := receive(t, joiner, "the joiner's result"); r.err != nil || r.value != 42 {
		t.Fatalf("joiner with stale-if-error: got (%d, %v), want stale (42, nil)", r.value, r.err)
	}
}

func TestNegativeHardTimeoutFailsAtOnce(t *testing.T) {
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	g := newGate()
	defer close(g.release)

	caller := getOrSetAsync(context.Background(), c, "answer", g.factory(42, nil), shored.WithHardTimeout(-time.Nanosecond))
	r := receive(t, caller, "GetOrSet to return without the clock advancing")

	if !errors.Is(r.err, shored.ErrFactoryTimeout) {
		t.Fatalf("GetOrSet with a negative hard timeout: got (%d, %v), want error %v", r.value, r.err, shored.ErrFactoryTimeout)
	}
}

func TestNegativeFallbackAfterReturnsFallbackAtOnce(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	ttl := time.Minute
	staleIfError := shored.WithStaleIfError(time.Hour, 30*time.Second)
	g := newGate()
	defer close(g.release)

	if err := c.Set(ctx, "answer", 42, shored.WithTTL(ttl), staleIfError); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(ttl + time.Nanosecond)

	caller := getOrSetAsync(ctx, c, "answer", g.factory(7, nil), staleIfError, shored.WithFallbackAfter(-time.Nanosecond))
	r := receive(t, caller, "GetOrSet to return without the clock advancing")

	if r.err != nil || r.value != 42 {
		t.Fatalf("GetOrSet with a negative fallback delay: got (%d, %v), want stale (42, nil)", r.value, r.err)
	}
}

func TestNegativeHardTimeoutWinsOverPositiveFallbackAfter(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	ttl := time.Minute
	staleIfError := shored.WithStaleIfError(time.Hour, 30*time.Second)
	g := newGate()
	defer close(g.release)

	if err := c.Set(ctx, "answer", 42, shored.WithTTL(ttl), staleIfError); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(ttl + time.Nanosecond)

	caller := getOrSetAsync(ctx, c, "answer", g.factory(7, nil), staleIfError,
		shored.WithFallbackAfter(100*time.Millisecond), shored.WithHardTimeout(-time.Nanosecond))
	r := receive(t, caller, "GetOrSet to return without the clock advancing")

	if r.err != nil || r.value != 42 {
		t.Fatalf("GetOrSet with a negative hard timeout and a positive fallback delay: got (%d, %v), want stale (42, nil)", r.value, r.err)
	}
}

func TestZeroTimeoutsMeanNoTimeout(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	ttl := time.Minute
	staleIfError := shored.WithStaleIfError(time.Hour, 30*time.Second)
	g := newGate()

	if err := c.Set(ctx, "answer", 42, shored.WithTTL(ttl), staleIfError); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(ttl + time.Nanosecond)

	caller := getOrSetAsync(ctx, c, "answer", g.factory(7, nil), staleIfError,
		shored.WithFallbackAfter(0), shored.WithHardTimeout(0))
	receive(t, g.started, "the factory to start")
	close(g.release)
	r := receive(t, caller, "GetOrSet to return the factory's value")

	if r.err != nil || r.value != 7 {
		t.Fatalf("GetOrSet with zero timeouts: got (%d, %v), want the factory's (7, nil)", r.value, r.err)
	}
}

func TestCallerIsReleasedWhenRunLifetimeEnds(t *testing.T) {
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	lifetime := time.Minute
	g := newGate()
	defer close(g.release)

	caller := getOrSetAsync(context.Background(), c, "answer", g.factory(7, nil), shored.WithRunLifetime(lifetime))
	waitForTimers(t, clock, 1)

	clock.Advance(lifetime)
	r := receive(t, caller, "GetOrSet to return when the run's lifetime ends")

	if !errors.Is(r.err, shored.ErrFactoryTimeout) {
		t.Fatalf("GetOrSet on a run past its lifetime: got (%d, %v), want error %v", r.value, r.err, shored.ErrFactoryTimeout)
	}
}

func TestNewRunStartsAfterStuckRunLifetimeEnds(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	lifetime := time.Minute
	g := newGate()
	defer close(g.release)

	stuck := getOrSetAsync(ctx, c, "answer", g.factory(7, nil), shored.WithRunLifetime(lifetime))
	waitForTimers(t, clock, 1)
	clock.Advance(lifetime)
	receive(t, stuck, "the stuck run's caller to be released")

	v, err := c.GetOrSet(ctx, "answer", func(ctx context.Context) (int, error) {
		return 42, nil
	})

	if err != nil || v != 42 {
		t.Fatalf("GetOrSet after the stuck run's lifetime: got (%d, %v), want a new run's (42, nil)", v, err)
	}
}

func TestLateResultOfRunPastLifetimeIsDiscarded(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	finished := make(chan struct{}, 1)
	shored.OnFinish(c, func() { finished <- struct{}{} })
	lifetime := time.Minute
	g := newGate()

	stuck := getOrSetAsync(ctx, c, "answer", g.factory(7, nil), shored.WithRunLifetime(lifetime))
	waitForTimers(t, clock, 1)
	clock.Advance(lifetime)
	receive(t, stuck, "the stuck run's caller to be released")

	close(g.release)
	receive(t, finished, "the stuck factory to finish late")

	if v, ok, _ := c.Get(ctx, "answer"); ok {
		t.Fatalf("Get after the late result: got hit with value %d, want miss", v)
	}
}

func TestStuckRunFinishingLateKeepsNewerRunRegistered(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	joined := make(chan struct{}, 1)
	shored.OnJoin(c, func() { joined <- struct{}{} })
	finished := make(chan struct{}, 1)
	shored.OnFinish(c, func() { finished <- struct{}{} })
	lifetime := time.Minute
	stuckGate := newGate()
	newerGate := newGate()

	stuck := getOrSetAsync(ctx, c, "answer", stuckGate.factory(7, nil), shored.WithRunLifetime(lifetime))
	waitForTimers(t, clock, 1)
	clock.Advance(lifetime)
	receive(t, stuck, "the stuck run's caller to be released")

	newer := getOrSetAsync(ctx, c, "answer", newerGate.factory(42, nil))
	receive(t, newerGate.started, "the newer run's factory to start")
	close(stuckGate.release)
	receive(t, finished, "the stuck factory to finish late")

	third := getOrSetAsync(ctx, c, "answer", func(ctx context.Context) (int, error) {
		t.Error("third factory called: the newer run was unregistered")
		return 0, nil
	})
	receive(t, joined, "the third caller to join the newer run")
	close(newerGate.release)

	for _, r := range []result{receive(t, newer, "the newer run's result"), receive(t, third, "the third caller's result")} {
		if r.err != nil || r.value != 42 {
			t.Errorf("GetOrSet on the newer run: got (%d, %v), want (42, nil)", r.value, r.err)
		}
	}
}

func TestFactoryContextIsCancelledWhenRunLifetimeEnds(t *testing.T) {
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	lifetime := time.Minute
	release := make(chan struct{})
	defer close(release)
	cancelled := make(chan error, 1)

	getOrSetAsync(context.Background(), c, "answer", func(ctx context.Context) (int, error) {
		select {
		case <-ctx.Done():
			cancelled <- ctx.Err()
			return 0, ctx.Err()
		case <-release:
			return 7, nil
		}
	}, shored.WithRunLifetime(lifetime))
	waitForTimers(t, clock, 1)

	clock.Advance(lifetime)

	if err := receive(t, cancelled, "the factory's context to be cancelled"); !errors.Is(err, context.Canceled) {
		t.Fatalf("factory context after the run's lifetime: got error %v, want %v", err, context.Canceled)
	}
}

func TestRunLifetimeEndReturnsStaleFallback(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	ttl := time.Minute
	lifetime := time.Minute
	staleIfError := shored.WithStaleIfError(time.Hour, 30*time.Second)
	g := newGate()
	defer close(g.release)

	if err := c.Set(ctx, "answer", 42, shored.WithTTL(ttl), staleIfError); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(ttl + time.Nanosecond)

	caller := getOrSetAsync(ctx, c, "answer", g.factory(7, nil), staleIfError, shored.WithRunLifetime(lifetime))
	waitForTimers(t, clock, 1)
	clock.Advance(lifetime)
	r := receive(t, caller, "GetOrSet to return when the run's lifetime ends")

	if r.err != nil || r.value != 42 {
		t.Fatalf("GetOrSet with stale-if-error past the run's lifetime: got (%d, %v), want stale (42, nil)", r.value, r.err)
	}
}

func TestRunLifetimeDefaultsToOneMinute(t *testing.T) {
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	g := newGate()
	defer close(g.release)

	caller := getOrSetAsync(context.Background(), c, "answer", g.factory(7, nil))
	waitForTimers(t, clock, 1)
	clock.Advance(time.Minute)
	r := receive(t, caller, "GetOrSet to return when the default lifetime ends")

	if !errors.Is(r.err, shored.ErrFactoryTimeout) {
		t.Fatalf("GetOrSet on a run past the default lifetime: got (%d, %v), want error %v", r.value, r.err, shored.ErrFactoryTimeout)
	}
}

func TestDefaultRunLifetimeGivenToNewReplacesBuiltInDefault(t *testing.T) {
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	lifetime := 30 * time.Second
	c := shored.New[int](shored.WithClock(clock), shored.WithDefaultRunLifetime(lifetime))
	g := newGate()
	defer close(g.release)

	caller := getOrSetAsync(context.Background(), c, "answer", g.factory(7, nil))
	waitForTimers(t, clock, 1)
	clock.Advance(lifetime)
	r := receive(t, caller, "GetOrSet to return when the cache's default lifetime ends")

	if !errors.Is(r.err, shored.ErrFactoryTimeout) {
		t.Fatalf("GetOrSet on a run past the cache's default lifetime: got (%d, %v), want error %v", r.value, r.err, shored.ErrFactoryTimeout)
	}
}

func TestZeroRunLifetimeMeansNoLimit(t *testing.T) {
	cases := []struct {
		name      string
		cacheOpts []shored.Option
		callOpts  []shored.EntryOption
	}{
		{name: "per call", callOpts: []shored.EntryOption{shored.WithRunLifetime(0)}},
		{name: "cache default", cacheOpts: []shored.Option{shored.WithDefaultRunLifetime(0)}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
			c := shored.New[int](append([]shored.Option{shored.WithClock(clock)}, tc.cacheOpts...)...)
			g := newGate()

			caller := getOrSetAsync(context.Background(), c, "answer", g.factory(7, nil), tc.callOpts...)
			receive(t, g.started, "the factory to start")
			if got := clock.Pending(); got != 0 {
				t.Errorf("pending timers with a zero lifetime: got %d, want 0", got)
			}
			close(g.release)

			if r := receive(t, caller, "GetOrSet to return the factory's value"); r.err != nil || r.value != 7 {
				t.Fatalf("GetOrSet with a zero lifetime: got (%d, %v), want the factory's (7, nil)", r.value, r.err)
			}
		})
	}
}

func TestNegativeRunLifetimeEndsRunAtOnce(t *testing.T) {
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	g := newGate()
	defer close(g.release)

	caller := getOrSetAsync(context.Background(), c, "answer", g.factory(7, nil), shored.WithRunLifetime(-time.Nanosecond))
	r := receive(t, caller, "GetOrSet to return without the clock advancing")

	if !errors.Is(r.err, shored.ErrFactoryTimeout) {
		t.Fatalf("GetOrSet with a negative lifetime: got (%d, %v), want error %v", r.value, r.err, shored.ErrFactoryTimeout)
	}
}

// cancellableFactory returns a factory that waits for release or for its
// context to end, reporting the context's error on cancelled when it ends.
func cancellableFactory(release <-chan struct{}, cancelled chan<- error) shored.Factory[int] {
	return func(ctx context.Context) (int, error) {
		select {
		case <-ctx.Done():
			cancelled <- ctx.Err()
			return 0, ctx.Err()
		case <-release:
			return 7, nil
		}
	}
}

func TestFactoryIsCancelledWhenOnlyCallerTimesOutWithoutBackgroundCompletion(t *testing.T) {
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	hardTimeout := 100 * time.Millisecond
	release := make(chan struct{})
	defer close(release)
	cancelled := make(chan error, 1)

	caller := getOrSetAsync(context.Background(), c, "answer", cancellableFactory(release, cancelled),
		shored.WithHardTimeout(hardTimeout), shored.WithoutBackgroundCompletion())
	waitForTimers(t, clock, 2)
	clock.Advance(hardTimeout)
	if r := receive(t, caller, "GetOrSet to time out"); !errors.Is(r.err, shored.ErrFactoryTimeout) {
		t.Fatalf("GetOrSet past the hard timeout: got (%d, %v), want error %v", r.value, r.err, shored.ErrFactoryTimeout)
	}

	if err := receive(t, cancelled, "the factory's context to be cancelled"); !errors.Is(err, context.Canceled) {
		t.Fatalf("factory context after its only caller left: got error %v, want %v", err, context.Canceled)
	}
}

func TestFactoryIsCancelledOnlyWhenLastCallerLeaves(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	joined := make(chan struct{}, 1)
	shored.OnJoin(c, func() { joined <- struct{}{} })
	starterTimeout := 100 * time.Millisecond
	joinerTimeout := 200 * time.Millisecond
	release := make(chan struct{})
	defer close(release)
	factoryCtx := make(chan context.Context, 1)

	starter := getOrSetAsync(ctx, c, "answer", func(ctx context.Context) (int, error) {
		factoryCtx <- ctx
		<-release
		return 7, nil
	}, shored.WithHardTimeout(starterTimeout), shored.WithoutBackgroundCompletion())
	fctx := receive(t, factoryCtx, "the factory to start")
	joiner := getOrSetAsync(ctx, c, "answer", failingFactory, shored.WithHardTimeout(joinerTimeout))
	receive(t, joined, "the joiner to attach to the run")
	waitForTimers(t, clock, 3)

	clock.Advance(starterTimeout)
	receive(t, starter, "the starter to time out")
	if err := fctx.Err(); err != nil {
		t.Fatalf("factory context after the starter left, with the joiner still waiting: got error %v, want nil", err)
	}

	clock.Advance(joinerTimeout - starterTimeout)
	receive(t, joiner, "the joiner to time out")
	if err := fctx.Err(); !errors.Is(err, context.Canceled) {
		t.Fatalf("factory context after the last caller left: got error %v, want %v", err, context.Canceled)
	}
}

func TestNewRunStartsAfterLastCallerLeftWithoutBackgroundCompletion(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	hardTimeout := 100 * time.Millisecond
	g := newGate()
	defer close(g.release)

	caller := getOrSetAsync(ctx, c, "answer", g.factory(7, nil),
		shored.WithHardTimeout(hardTimeout), shored.WithoutBackgroundCompletion())
	waitForTimers(t, clock, 2)
	clock.Advance(hardTimeout)
	receive(t, caller, "the only caller to time out")

	next := getOrSetAsync(ctx, c, "answer", func(ctx context.Context) (int, error) {
		return 42, nil
	})

	if r := receive(t, next, "the next caller to get a new run's value"); r.err != nil || r.value != 42 {
		t.Fatalf("GetOrSet after the last caller left: got (%d, %v), want a new run's (42, nil)", r.value, r.err)
	}
}

func TestFactoryIsCancelledWhenOnlyCallerContextEndsWithoutBackgroundCompletion(t *testing.T) {
	c := shored.New[int]()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	release := make(chan struct{})
	defer close(release)
	factoryCtx := make(chan context.Context, 1)

	caller := getOrSetAsync(ctx, c, "answer", func(ctx context.Context) (int, error) {
		factoryCtx <- ctx
		<-release
		return 7, nil
	}, shored.WithoutBackgroundCompletion())
	fctx := receive(t, factoryCtx, "the factory to start")

	cancel()
	if r := receive(t, caller, "the caller to return"); !errors.Is(r.err, context.Canceled) {
		t.Fatalf("GetOrSet after its context ended: got (%d, %v), want error %v", r.value, r.err, context.Canceled)
	}

	if err := fctx.Err(); !errors.Is(err, context.Canceled) {
		t.Fatalf("factory context after its only caller's context ended: got error %v, want %v", err, context.Canceled)
	}
}

func TestHitPastEagerThresholdReturnsCachedValueAndRefreshesInBackground(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	finished := make(chan struct{}, 1)
	shored.OnFinish(c, func() { finished <- struct{}{} })
	opts := []shored.EntryOption{shored.WithTTL(10 * time.Minute), shored.WithEagerRefresh(0.8)}
	if err := c.Set(ctx, "answer", 1, opts...); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(9 * time.Minute)
	g := newGate()

	// The factory is still blocked: a hit that waited for it would time out here.
	res := receive(t, getOrSetAsync(ctx, c, "answer", g.factory(2, nil), opts...), "the hit to return")

	if res.err != nil || res.value != 1 {
		t.Fatalf("GetOrSet past the threshold: got (%d, %v), want the cached (1, nil)", res.value, res.err)
	}
	receive(t, g.started, "the refresh to start")
	close(g.release)
	receive(t, finished, "the refresh to finish")
	if v, ok, _ := c.Get(ctx, "answer"); !ok || v != 2 {
		t.Fatalf("Get after the refresh: got (%d, %t), want (2, true)", v, ok)
	}
}

func TestHitAtEagerThresholdDoesNotRefresh(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	opts := []shored.EntryOption{shored.WithTTL(10 * time.Minute), shored.WithEagerRefresh(0.8)}
	if err := c.Set(ctx, "answer", 1, opts...); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(8 * time.Minute)

	v, err := c.GetOrSet(ctx, "answer", func(ctx context.Context) (int, error) {
		return 2, nil
	}, opts...)

	if err != nil || v != 1 {
		t.Fatalf("GetOrSet at the threshold: got (%d, %v), want the cached (1, nil)", v, err)
	}
	// A run starts its lifetime timer before GetOrSet returns.
	if n := clock.Pending(); n != 0 {
		t.Fatalf("GetOrSet at the threshold started a refresh: %d timers pending, want 0", n)
	}
}

func TestDueHitWhileRefreshRunsStartsNoSecondRun(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	finished := make(chan struct{}, 1)
	shored.OnFinish(c, func() { finished <- struct{}{} })
	opts := []shored.EntryOption{shored.WithTTL(10 * time.Minute), shored.WithEagerRefresh(0.8)}
	if err := c.Set(ctx, "answer", 1, opts...); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(9 * time.Minute)
	refreshing := newGate()
	defer func() {
		close(refreshing.release)
		receive(t, finished, "the refresh to finish")
	}()
	receive(t, getOrSetAsync(ctx, c, "answer", refreshing.factory(2, nil), opts...), "the first hit to return")
	receive(t, refreshing.started, "the refresh to start")

	// The refresh is still blocked: a hit that joined it would time out here.
	res := receive(t, getOrSetAsync(ctx, c, "answer", newGate().factory(3, nil), opts...), "the second hit to return")

	if res.err != nil || res.value != 1 {
		t.Fatalf("second GetOrSet during the refresh: got (%d, %v), want the cached (1, nil)", res.value, res.err)
	}
	// Each run starts its lifetime timer before GetOrSet returns.
	if n := clock.Pending(); n != 1 {
		t.Fatalf("second GetOrSet during the refresh: %d timers pending, want 1, the running refresh's", n)
	}
}

func TestMissAfterExpiryJoinsRunningEagerRefresh(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	// No run lifetime, so the refresh outlives the value's expiry.
	c := shored.New[int](shored.WithClock(clock), shored.WithDefaultRunLifetime(0))
	joined := make(chan struct{}, 1)
	shored.OnJoin(c, func() { joined <- struct{}{} })
	opts := []shored.EntryOption{shored.WithTTL(10 * time.Minute), shored.WithEagerRefresh(0.8)}
	if err := c.Set(ctx, "answer", 1, opts...); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(9 * time.Minute)
	refreshing := newGate()
	receive(t, getOrSetAsync(ctx, c, "answer", refreshing.factory(2, nil), opts...), "the hit to return")
	receive(t, refreshing.started, "the refresh to start")
	clock.Advance(2 * time.Minute)

	miss := getOrSetAsync(ctx, c, "answer", func(ctx context.Context) (int, error) {
		return 3, nil
	}, opts...)
	receive(t, joined, "the miss to join the refresh")
	close(refreshing.release)
	res := receive(t, miss, "the miss to return")

	if res.err != nil || res.value != 2 {
		t.Fatalf("GetOrSet after expiry: got (%d, %v), want the refresh's (2, nil)", res.value, res.err)
	}
}

func TestHitAfterFailedEagerRefreshDoesNotRefreshAgain(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	finished := make(chan struct{}, 1)
	shored.OnFinish(c, func() { finished <- struct{}{} })
	opts := []shored.EntryOption{shored.WithTTL(10 * time.Minute), shored.WithEagerRefresh(0.8)}
	if err := c.Set(ctx, "answer", 1, opts...); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(9 * time.Minute)
	if _, err := c.GetOrSet(ctx, "answer", failingFactory, opts...); err != nil {
		t.Fatalf("GetOrSet past the threshold: unexpected error: %v", err)
	}
	receive(t, finished, "the failed refresh to finish")

	v, err := c.GetOrSet(ctx, "answer", func(ctx context.Context) (int, error) {
		return 2, nil
	}, opts...)

	if err != nil || v != 1 {
		t.Fatalf("GetOrSet after the failed refresh: got (%d, %v), want the cached (1, nil)", v, err)
	}
	// A run starts its lifetime timer before GetOrSet returns.
	if n := clock.Pending(); n != 0 {
		t.Fatalf("GetOrSet after the failed refresh started another: %d timers pending, want 0", n)
	}
}

func TestFailedEagerRefreshUnderStaleIfErrorKeepsExpiry(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	finished := make(chan struct{}, 1)
	shored.OnFinish(c, func() { finished <- struct{}{} })
	// A fallback stored at minute 9 would expire at 9:30, before the value's 10:00.
	opts := []shored.EntryOption{
		shored.WithTTL(10 * time.Minute),
		shored.WithEagerRefresh(0.8),
		shored.WithStaleIfError(time.Hour, 30*time.Second),
	}
	if err := c.Set(ctx, "answer", 1, opts...); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(9 * time.Minute)
	if _, err := c.GetOrSet(ctx, "answer", failingFactory, opts...); err != nil {
		t.Fatalf("GetOrSet past the threshold: unexpected error: %v", err)
	}
	receive(t, finished, "the failed refresh to finish")

	clock.Advance(45 * time.Second)

	if v, ok, _ := c.Get(ctx, "answer"); !ok || v != 1 {
		t.Fatalf("Get at 9:45 after the failed refresh: got (%d, %t), want (1, true)", v, ok)
	}
}

func TestEagerRefreshFailingAfterExpiryStoresStaleFallback(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	// No run lifetime, so the refresh outlives the value's expiry.
	c := shored.New[int](shored.WithClock(clock), shored.WithDefaultRunLifetime(0))
	finished := make(chan struct{}, 1)
	shored.OnFinish(c, func() { finished <- struct{}{} })
	opts := []shored.EntryOption{
		shored.WithTTL(10 * time.Minute),
		shored.WithEagerRefresh(0.8),
		shored.WithStaleIfError(time.Hour, 30*time.Second),
	}
	if err := c.Set(ctx, "answer", 1, opts...); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(9 * time.Minute)
	refreshing := newGate()
	receive(t, getOrSetAsync(ctx, c, "answer", refreshing.factory(0, errDatabaseDown), opts...), "the hit to return")
	receive(t, refreshing.started, "the refresh to start")
	clock.Advance(2 * time.Minute)
	close(refreshing.release)
	receive(t, finished, "the failed refresh to finish")

	v, err := c.GetOrSet(ctx, "answer", func(ctx context.Context) (int, error) {
		return 2, nil
	}, opts...)

	if err != nil || v != 1 {
		t.Fatalf("GetOrSet within the retry-after window after the failed refresh: got (%d, %v), want the fallback (1, nil)", v, err)
	}
}

func TestEagerRefreshCompletesWhenJoinedCallerLeavesWithoutBackgroundCompletion(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	// No run lifetime, so the refresh outlives the value's expiry.
	c := shored.New[int](shored.WithClock(clock), shored.WithDefaultRunLifetime(0))
	joined := make(chan struct{}, 1)
	shored.OnJoin(c, func() { joined <- struct{}{} })
	finished := make(chan struct{}, 1)
	shored.OnFinish(c, func() { finished <- struct{}{} })
	opts := []shored.EntryOption{shored.WithTTL(10 * time.Minute), shored.WithEagerRefresh(0.8)}
	if err := c.Set(ctx, "answer", 1, opts...); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(9 * time.Minute)
	refreshing := newGate()
	hitOpts := append(opts, shored.WithoutBackgroundCompletion())
	receive(t, getOrSetAsync(ctx, c, "answer", refreshing.factory(2, nil), hitOpts...), "the hit to return")
	receive(t, refreshing.started, "the refresh to start")
	clock.Advance(2 * time.Minute)
	missCtx, cancelMiss := context.WithCancel(ctx)
	miss := getOrSetAsync(missCtx, c, "answer", failingFactory, opts...)
	receive(t, joined, "the miss to join the refresh")

	cancelMiss()
	receive(t, miss, "the miss to leave")
	close(refreshing.release)
	receive(t, finished, "the refresh to finish")

	if v, ok, _ := c.Get(ctx, "answer"); !ok || v != 2 {
		t.Fatalf("Get after the refresh its only waiter left: got (%d, %t), want (2, true)", v, ok)
	}
}

func TestHitAfterEagerRefreshOutlivedItsLifetimeDoesNotRefreshAgain(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	finished := make(chan struct{}, 1)
	shored.OnFinish(c, func() { finished <- struct{}{} })
	lifetime := 30 * time.Second
	opts := []shored.EntryOption{
		shored.WithTTL(10 * time.Minute),
		shored.WithEagerRefresh(0.8),
		shored.WithRunLifetime(lifetime),
	}
	if err := c.Set(ctx, "answer", 1, opts...); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(9 * time.Minute)
	// The factory returns only once the run's lifetime cancels it.
	untilCancelled := func(ctx context.Context) (int, error) {
		<-ctx.Done()
		return 0, ctx.Err()
	}
	if _, err := c.GetOrSet(ctx, "answer", untilCancelled, opts...); err != nil {
		t.Fatalf("GetOrSet past the threshold: unexpected error: %v", err)
	}
	clock.Advance(lifetime)
	receive(t, finished, "the refresh to end")

	v, err := c.GetOrSet(ctx, "answer", func(ctx context.Context) (int, error) {
		return 2, nil
	}, opts...)

	if err != nil || v != 1 {
		t.Fatalf("GetOrSet after the refresh outlived its lifetime: got (%d, %v), want the cached (1, nil)", v, err)
	}
	// A run starts its lifetime timer before GetOrSet returns.
	if n := clock.Pending(); n != 0 {
		t.Fatalf("GetOrSet after the refresh outlived its lifetime started another: %d timers pending, want 0", n)
	}
}

func TestEagerRefreshByCallerWithoutOptionStoresValueThatIsNotEager(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	finished := make(chan struct{}, 1)
	shored.OnFinish(c, func() { finished <- struct{}{} })
	ttl := shored.WithTTL(10 * time.Minute)
	if err := c.Set(ctx, "answer", 1, ttl, shored.WithEagerRefresh(0.8)); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(9 * time.Minute)
	if _, err := c.GetOrSet(ctx, "answer", func(ctx context.Context) (int, error) {
		return 2, nil
	}, ttl); err != nil {
		t.Fatalf("GetOrSet past the threshold: unexpected error: %v", err)
	}
	receive(t, finished, "the refresh to finish")
	// The refreshed value lives until minute 19; with the option, it would be due from minute 17.
	clock.Advance(9 * time.Minute)

	v, err := c.GetOrSet(ctx, "answer", func(ctx context.Context) (int, error) {
		return 3, nil
	}, ttl)

	if err != nil || v != 2 {
		t.Fatalf("GetOrSet at minute 18: got (%d, %v), want the refreshed (2, nil)", v, err)
	}
	// A run starts its lifetime timer before GetOrSet returns.
	if n := clock.Pending(); n != 0 {
		t.Fatalf("GetOrSet at minute 18 refreshed a value stored without the option: %d timers pending, want 0", n)
	}
}

func TestNegativeEagerThresholdNeverRefreshes(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	opts := []shored.EntryOption{shored.WithTTL(10 * time.Minute), shored.WithEagerRefresh(-0.5)}
	if err := c.Set(ctx, "answer", 1, opts...); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(time.Minute)

	v, err := c.GetOrSet(ctx, "answer", func(ctx context.Context) (int, error) {
		return 2, nil
	}, opts...)

	if err != nil || v != 1 {
		t.Fatalf("GetOrSet with a negative threshold: got (%d, %v), want the cached (1, nil)", v, err)
	}
	// A run starts its lifetime timer before GetOrSet returns.
	if n := clock.Pending(); n != 0 {
		t.Fatalf("GetOrSet with a negative threshold started a refresh: %d timers pending, want 0", n)
	}
}

func TestSetDuringEagerRefreshIsNotOverwrittenByIt(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	finished := make(chan struct{}, 1)
	shored.OnFinish(c, func() { finished <- struct{}{} })
	opts := []shored.EntryOption{shored.WithTTL(10 * time.Minute), shored.WithEagerRefresh(0.8)}
	if err := c.Set(ctx, "answer", 1, opts...); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(9 * time.Minute)
	refreshing := newGate()
	receive(t, getOrSetAsync(ctx, c, "answer", refreshing.factory(2, nil), opts...), "the hit to return")
	receive(t, refreshing.started, "the refresh to start")

	if err := c.Set(ctx, "answer", 5); err != nil {
		t.Fatalf("Set during the refresh: unexpected error: %v", err)
	}
	close(refreshing.release)
	receive(t, finished, "the refresh to finish")

	if v, ok, _ := c.Get(ctx, "answer"); !ok || v != 5 {
		t.Fatalf("Get after the refresh: got (%d, %t), want the newer Set's (5, true)", v, ok)
	}
}

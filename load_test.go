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

func TestGetOrLoadReturnsLoaderValueOnMiss(t *testing.T) {
	c := shored.New[int]()

	v, err := c.GetOrLoad(context.Background(), "answer", func(ctx context.Context) (int, error) {
		return 42, nil
	})

	if err != nil {
		t.Fatalf("GetOrLoad: unexpected error: %v", err)
	}
	if v != 42 {
		t.Fatalf("GetOrLoad: got %d, want 42", v)
	}
}

func TestGetOrLoadReturnsLoaderErrorAndCachesNothing(t *testing.T) {
	ctx := context.Background()
	c := shored.New[int]()
	errLoader := errors.New("database down")

	v, err := c.GetOrLoad(ctx, "answer", func(ctx context.Context) (int, error) {
		return 7, errLoader
	})

	if !errors.Is(err, errLoader) {
		t.Fatalf("GetOrLoad: got error %v, want %v", err, errLoader)
	}
	if v != 0 {
		t.Fatalf("GetOrLoad: got value %d alongside an error, want the zero value", v)
	}
	if v, ok, _ := c.Get(ctx, "answer"); ok {
		t.Fatalf("Get after failed GetOrLoad: got hit with value %d, want miss", v)
	}
}

func TestGetOrLoadStoresLoaderValue(t *testing.T) {
	ctx := context.Background()
	c := shored.New[int]()

	if _, err := c.GetOrLoad(ctx, "answer", func(ctx context.Context) (int, error) {
		return 42, nil
	}); err != nil {
		t.Fatalf("GetOrLoad: unexpected error: %v", err)
	}

	v, ok, _ := c.Get(ctx, "answer")
	if !ok || v != 42 {
		t.Fatalf("Get after GetOrLoad: got (%d, %t), want (42, true)", v, ok)
	}
}

func TestTTLGivenToGetOrLoadAppliesToStoredValue(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	ttl := 5 * time.Minute

	if _, err := c.GetOrLoad(ctx, "answer", func(ctx context.Context) (int, error) {
		return 42, nil
	}, shored.WithTTL(ttl)); err != nil {
		t.Fatalf("GetOrLoad: unexpected error: %v", err)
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

func TestGetOrLoadReturnsCachedValueWithoutCallingLoader(t *testing.T) {
	ctx := context.Background()
	c := shored.New[int]()

	if err := c.Set(ctx, "answer", 42); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}

	v, err := c.GetOrLoad(ctx, "answer", func(ctx context.Context) (int, error) {
		t.Error("loader called on a hit")
		return 0, nil
	})

	if err != nil {
		t.Fatalf("GetOrLoad: unexpected error: %v", err)
	}
	if v != 42 {
		t.Fatalf("GetOrLoad: got %d, want 42", v)
	}
}

func TestConcurrentMissesShareOneLoaderRun(t *testing.T) {
	ctx := context.Background()
	joined := make(chan struct{}, 1)
	c := shored.New[int](
		shored.WithOnJoin(func() { joined <- struct{}{} }),
	)

	var calls atomic.Int32
	started := make(chan struct{})
	release := make(chan struct{})

	first := getOrLoadAsync(ctx, c, "answer", func(ctx context.Context) (int, error) {
		calls.Add(1)
		close(started)
		<-release
		return 42, nil
	})
	receive(t, started, "the first loader to start")

	second := getOrLoadAsync(ctx, c, "answer", func(ctx context.Context) (int, error) {
		calls.Add(1)
		return 0, nil
	})
	receive(t, joined, "the second caller to join the running loader")
	close(release)

	for _, r := range []result{receive(t, first, "the first result"), receive(t, second, "the second result")} {
		if r.err != nil || r.value != 42 {
			t.Errorf("GetOrLoad: got (%d, %v), want (42, nil)", r.value, r.err)
		}
	}
	if n := calls.Load(); n != 1 {
		t.Errorf("loader calls: got %d, want 1", n)
	}
}

func TestPanickingLoaderReturnsErrorAndNextCallRetries(t *testing.T) {
	ctx := context.Background()
	c := shored.New[int]()

	_, err := c.GetOrLoad(ctx, "answer", func(ctx context.Context) (int, error) {
		panic("boom")
	})
	if err == nil || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("GetOrLoad with panicking loader: got error %v, want one mentioning %q", err, "boom")
	}

	v, err := c.GetOrLoad(ctx, "answer", func(ctx context.Context) (int, error) {
		return 42, nil
	})
	if err != nil || v != 42 {
		t.Fatalf("GetOrLoad after panic: got (%d, %v), want (42, nil)", v, err)
	}
}

func TestLoaderExitingWithoutReturningIsAFailure(t *testing.T) {
	ctx := context.Background()
	c := shored.New[int]()

	v, err := c.GetOrLoad(ctx, "answer", func(ctx context.Context) (int, error) {
		runtime.Goexit()
		return 7, nil
	})
	if err == nil {
		t.Fatalf("GetOrLoad with a loader that called Goexit: got (%d, nil), want an error", v)
	}

	v, err = c.GetOrLoad(ctx, "answer", func(ctx context.Context) (int, error) {
		return 42, nil
	})
	if err != nil || v != 42 {
		t.Fatalf("GetOrLoad after Goexit: got (%d, %v), want (42, nil)", v, err)
	}
}

type traceIDKey struct{}

func TestLoaderContextKeepsCallerValuesButNotCancellation(t *testing.T) {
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

	caller := getOrLoadAsync(ctx, c, "answer", func(ctx context.Context) (int, error) {
		close(started)
		<-release
		observed <- observation{err: ctx.Err(), traceID: ctx.Value(traceIDKey{})}
		return 42, nil
	})
	receive(t, started, "the loader to start")

	cancel()
	receive(t, caller, "the cancelled caller to return")
	close(release)

	o := receive(t, observed, "the loader to report its context")
	if o.err != nil {
		t.Errorf("loader context: got error %v after the caller was cancelled, want nil", o.err)
	}
	if o.traceID != "trace-1" {
		t.Errorf("loader context value: got %v, want %q", o.traceID, "trace-1")
	}
}

func TestCancelledCallerReturnsWhileLoaderFinishesAndCaches(t *testing.T) {
	c := shored.New[int]()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	g := newGate()

	caller := getOrLoadAsync(ctx, c, "answer", g.loader(42, nil))
	receive(t, g.started, "the loader to start")

	cancel()
	r := receive(t, caller, "the cancelled caller to return")
	if !errors.Is(r.err, context.Canceled) {
		t.Fatalf("GetOrLoad after cancel: got error %v, want %v", r.err, context.Canceled)
	}

	close(g.release)
	v, err := c.GetOrLoad(context.Background(), "answer", func(ctx context.Context) (int, error) {
		t.Error("follow-up loader called: the abandoned run's value was not cached")
		return 0, nil
	})
	if err != nil || v != 42 {
		t.Fatalf("follow-up GetOrLoad: got (%d, %v), want (42, nil)", v, err)
	}
}

func TestStaleIfErrorServesStaleValueWhenLoaderFails(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	ttl := time.Minute
	staleIfError := shored.WithStaleIfError(time.Hour, 30*time.Second)

	if err := c.Set(ctx, "answer", 42, shored.WithTTL(ttl), staleIfError); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(ttl + time.Nanosecond)

	v, err := c.GetOrLoad(ctx, "answer", failingLoader, staleIfError)

	if err != nil || v != 42 {
		t.Fatalf("GetOrLoad with failing loader: got (%d, %v), want stale (42, nil)", v, err)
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
	v, err := c.GetOrLoad(ctx, "answer", func(ctx context.Context) (int, error) {
		called = true
		return 0, errDatabaseDown
	}, staleIfError)

	if !called {
		t.Errorf("loader not called after Expire, want the value treated as expired")
	}
	if err != nil || v != 42 {
		t.Fatalf("GetOrLoad after Expire with failing loader: got (%d, %v), want stale (42, nil)", v, err)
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

	v, err := c.GetOrLoad(ctx, "answer", failingLoader, shored.WithStaleIfError(time.Hour, 30*time.Second))

	if !errors.Is(err, errDatabaseDown) {
		t.Fatalf("GetOrLoad after expiring a value stored without stale-if-error: got (%d, %v), want error %v", v, err, errDatabaseDown)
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
	if v, err := c.GetOrLoad(ctx, "answer", failingLoader, staleIfError); err != nil || v != 42 {
		t.Fatalf("GetOrLoad falling back to the stale value: got (%d, %v), want stale (42, nil)", v, err)
	}

	clock.Advance(retryAfter)
	v, err := c.GetOrLoad(ctx, "answer", func(ctx context.Context) (int, error) {
		t.Errorf("loader called %v after falling back, want the fallback reused", retryAfter)
		return 0, nil
	}, staleIfError)
	if err != nil || v != 42 {
		t.Fatalf("GetOrLoad within the retry-after window: got (%d, %v), want (42, nil)", v, err)
	}

	clock.Advance(time.Nanosecond)
	v, err = c.GetOrLoad(ctx, "answer", func(ctx context.Context) (int, error) {
		return 7, nil
	}, staleIfError)
	if err != nil || v != 7 {
		t.Fatalf("GetOrLoad after the retry-after window: got (%d, %v), want fresh (7, nil)", v, err)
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
	if v, err := c.GetOrLoad(ctx, "answer", failingLoader, staleIfError); err != nil || v != 42 {
		t.Fatalf("GetOrLoad falling back to the stale value: got (%d, %v), want stale (42, nil)", v, err)
	}

	clock.Advance(maxAge - ttl)
	v, err := c.GetOrLoad(ctx, "answer", failingLoader, staleIfError)

	if !errors.Is(err, errDatabaseDown) {
		t.Fatalf("GetOrLoad past the original max age: got (%d, %v), want error %v", v, err, errDatabaseDown)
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
	if v, err := c.GetOrLoad(ctx, "answer", failingLoader, staleIfError); err != nil || v != 42 {
		t.Fatalf("GetOrLoad falling back to the stale value: got (%d, %v), want stale (42, nil)", v, err)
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

	v, err := c.GetOrLoad(ctx, "answer", failingLoader, staleIfError)

	if !errors.Is(err, errDatabaseDown) {
		t.Fatalf("GetOrLoad after max age: got (%d, %v), want error %v", v, err, errDatabaseDown)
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

	v, err := c.GetOrLoad(ctx, "answer", failingLoader, shored.WithStaleIfError(time.Hour, 30*time.Second))

	if !errors.Is(err, errDatabaseDown) {
		t.Fatalf("GetOrLoad with stale-if-error on a value stored without it: got (%d, %v), want error %v", v, err, errDatabaseDown)
	}
}

func TestWithoutStaleIfErrorOnCallLoaderErrorIsReturned(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	ttl := time.Minute

	if err := c.Set(ctx, "answer", 42, shored.WithTTL(ttl), shored.WithStaleIfError(time.Hour, 30*time.Second)); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(ttl + time.Nanosecond)

	v, err := c.GetOrLoad(ctx, "answer", failingLoader)

	if !errors.Is(err, errDatabaseDown) {
		t.Fatalf("GetOrLoad without stale-if-error: got (%d, %v), want error %v", v, err, errDatabaseDown)
	}
}

func TestTimeoutFailsWithErrLoadTimeout(t *testing.T) {
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	timeout := 100 * time.Millisecond
	g := newGate()
	defer close(g.release)

	caller := getOrLoadAsync(context.Background(), c, "answer", g.loader(42, nil), shored.WithTimeout(timeout))
	waitForTimers(t, clock, 2)

	clock.Advance(timeout)
	r := receive(t, caller, "GetOrLoad to return after the timeout")

	if !errors.Is(r.err, shored.ErrLoadTimeout) {
		t.Fatalf("GetOrLoad with a slow loader: got (%d, %v), want error %v", r.value, r.err, shored.ErrLoadTimeout)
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

	caller := getOrLoadAsync(ctx, c, "answer", g.loader(7, nil), staleIfError, shored.WithFallbackAfter(fallbackAfter))
	waitForTimers(t, clock, 2)

	clock.Advance(fallbackAfter)
	r := receive(t, caller, "GetOrLoad to return after the fallback delay")

	if r.err != nil || r.value != 42 {
		t.Fatalf("GetOrLoad past the fallback delay: got (%d, %v), want stale (42, nil)", r.value, r.err)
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

	first := getOrLoadAsync(ctx, c, "answer", g.loader(7, nil), staleIfError, shored.WithFallbackAfter(fallbackAfter))
	waitForTimers(t, clock, 2)
	clock.Advance(fallbackAfter)
	if r := receive(t, first, "GetOrLoad to return after the fallback delay"); r.err != nil || r.value != 42 {
		t.Fatalf("GetOrLoad past the fallback delay: got (%d, %v), want stale (42, nil)", r.value, r.err)
	}

	second := getOrLoadAsync(ctx, c, "answer", func(ctx context.Context) (int, error) {
		t.Error("second loader called while the fallback should be reused")
		return 0, nil
	}, staleIfError)
	if r := receive(t, second, "the second GetOrLoad to reuse the fallback"); r.err != nil || r.value != 42 {
		t.Fatalf("second GetOrLoad while the loader runs: got (%d, %v), want stale (42, nil)", r.value, r.err)
	}
}

func TestTimersAreStoppedWhenLoaderAnswersFirst(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	ttl := time.Minute
	staleIfError := shored.WithStaleIfError(time.Hour, 30*time.Second)

	if err := c.Set(ctx, "answer", 42, shored.WithTTL(ttl), staleIfError); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(ttl + time.Nanosecond)

	v, err := c.GetOrLoad(ctx, "answer", func(ctx context.Context) (int, error) {
		return 7, nil
	}, staleIfError, shored.WithFallbackAfter(100*time.Millisecond), shored.WithTimeout(time.Second))
	if err != nil || v != 7 {
		t.Fatalf("GetOrLoad with a fast loader: got (%d, %v), want (7, nil)", v, err)
	}

	if got := clock.Pending(); got != 0 {
		t.Fatalf("pending timers after GetOrLoad returned: got %d, want 0", got)
	}
}

func TestJoiningCallerUsesItsOwnTimeout(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	timeout := 100 * time.Millisecond
	g := newGate()

	first := getOrLoadAsync(ctx, c, "answer", g.loader(42, nil))
	receive(t, g.started, "the first loader to start")

	joiner := getOrLoadAsync(ctx, c, "answer", func(ctx context.Context) (int, error) {
		t.Error("joiner's loader called while a run is in progress")
		return 0, nil
	}, shored.WithTimeout(timeout))
	waitForTimers(t, clock, 2)

	clock.Advance(timeout)
	if r := receive(t, joiner, "the joiner to time out"); !errors.Is(r.err, shored.ErrLoadTimeout) {
		t.Fatalf("joiner past its timeout: got (%d, %v), want error %v", r.value, r.err, shored.ErrLoadTimeout)
	}

	close(g.release)
	if r := receive(t, first, "the first caller to get the loader's value"); r.err != nil || r.value != 42 {
		t.Fatalf("first caller without a timeout: got (%d, %v), want (42, nil)", r.value, r.err)
	}
}

func TestFallbackAfterIsIgnoredWithoutFallback(t *testing.T) {
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	fallbackAfter := 100 * time.Millisecond
	g := newGate()

	caller := getOrLoadAsync(context.Background(), c, "answer", g.loader(7, nil), shored.WithStaleIfError(time.Hour, 30*time.Second), shored.WithFallbackAfter(fallbackAfter), shored.WithTimeout(10*fallbackAfter))
	waitForTimers(t, clock, 2)

	clock.Advance(fallbackAfter)
	close(g.release)
	r := receive(t, caller, "GetOrLoad to return the loader's value")

	if r.err != nil || r.value != 7 {
		t.Fatalf("GetOrLoad past the fallback delay without a fallback: got (%d, %v), want the loader's (7, nil)", r.value, r.err)
	}
}

func TestTimeoutReturnsStaleFallback(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	ttl := time.Minute
	timeout := 100 * time.Millisecond
	staleIfError := shored.WithStaleIfError(time.Hour, 30*time.Second)
	g := newGate()
	defer close(g.release)

	if err := c.Set(ctx, "answer", 42, shored.WithTTL(ttl), staleIfError); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(ttl + time.Nanosecond)

	caller := getOrLoadAsync(ctx, c, "answer", g.loader(7, nil), staleIfError, shored.WithTimeout(timeout))
	waitForTimers(t, clock, 2)

	clock.Advance(timeout)
	r := receive(t, caller, "GetOrLoad to return after the timeout")

	if r.err != nil || r.value != 42 {
		t.Fatalf("GetOrLoad past the timeout with a fallback: got (%d, %v), want stale (42, nil)", r.value, r.err)
	}
}

func TestLoaderFinishingAfterTimeoutIsCached(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	timeout := 100 * time.Millisecond
	g := newGate()

	caller := getOrLoadAsync(ctx, c, "answer", g.loader(42, nil), shored.WithTimeout(timeout))
	waitForTimers(t, clock, 2)
	clock.Advance(timeout)
	if r := receive(t, caller, "GetOrLoad to return after the timeout"); !errors.Is(r.err, shored.ErrLoadTimeout) {
		t.Fatalf("GetOrLoad with a slow loader: got (%d, %v), want error %v", r.value, r.err, shored.ErrLoadTimeout)
	}

	close(g.release)
	v, err := c.GetOrLoad(ctx, "answer", func(ctx context.Context) (int, error) {
		t.Error("follow-up loader called: the timed-out loader's value was not cached")
		return 0, nil
	})
	if err != nil || v != 42 {
		t.Fatalf("follow-up GetOrLoad: got (%d, %v), want (42, nil)", v, err)
	}
}

func TestSetDuringRunIsNotOverwritten(t *testing.T) {
	ctx := context.Background()
	c := shored.New[int]()
	g := newGate()

	caller := getOrLoadAsync(ctx, c, "answer", g.loader(7, nil))
	receive(t, g.started, "the loader to start")

	if err := c.Set(ctx, "answer", 99); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	close(g.release)

	if r := receive(t, caller, "the caller to get the run's result"); r.err != nil || r.value != 7 {
		t.Fatalf("GetOrLoad waiting on the run: got (%d, %v), want the run's (7, nil)", r.value, r.err)
	}
	if v, ok, _ := c.Get(ctx, "answer"); !ok || v != 99 {
		t.Fatalf("Get after the run finished: got (%d, %t), want the newer (99, true)", v, ok)
	}
}

func TestDeleteDuringRunIsNotUndone(t *testing.T) {
	ctx := context.Background()
	c := shored.New[int]()
	g := newGate()

	caller := getOrLoadAsync(ctx, c, "answer", g.loader(7, nil))
	receive(t, g.started, "the loader to start")

	if err := c.Delete(ctx, "answer"); err != nil {
		t.Fatalf("Delete: unexpected error: %v", err)
	}
	close(g.release)

	if r := receive(t, caller, "the caller to get the run's result"); r.err != nil || r.value != 7 {
		t.Fatalf("GetOrLoad waiting on the run: got (%d, %v), want the run's (7, nil)", r.value, r.err)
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

	caller := getOrLoadAsync(ctx, c, "answer", g.loader(7, nil))
	receive(t, g.started, "the loader to start")

	if err := c.Expire(ctx, "answer"); err != nil {
		t.Fatalf("Expire: unexpected error: %v", err)
	}
	close(g.release)

	if r := receive(t, caller, "the caller to get the run's result"); r.err != nil || r.value != 7 {
		t.Fatalf("GetOrLoad waiting on the run: got (%d, %v), want the run's (7, nil)", r.value, r.err)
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

	caller := getOrLoadAsync(ctx, c, "answer", g.loader(7, nil), staleIfError, shored.WithFallbackAfter(fallbackAfter))
	waitForTimers(t, clock, 2)

	if err := c.Set(ctx, "answer", 99); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(fallbackAfter)

	if r := receive(t, caller, "GetOrLoad to return after the fallback delay"); r.err != nil || r.value != 42 {
		t.Fatalf("GetOrLoad past the fallback delay: got (%d, %v), want its fallback (42, nil)", r.value, r.err)
	}
	if v, ok, _ := c.Get(ctx, "answer"); !ok || v != 99 {
		t.Fatalf("Get after the fallback delay: got (%d, %t), want the newer (99, true)", v, ok)
	}
}

func TestJoinerWithoutStaleIfErrorGetsLoaderError(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	joined := make(chan struct{}, 1)
	c := shored.New[int](
		shored.WithClock(clock),
		shored.WithOnJoin(func() { joined <- struct{}{} }),
	)
	ttl := time.Minute
	staleIfError := shored.WithStaleIfError(time.Hour, 30*time.Second)

	if err := c.Set(ctx, "answer", 42, shored.WithTTL(ttl), staleIfError); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(ttl + time.Nanosecond)

	g := newGate()
	starter := getOrLoadAsync(ctx, c, "answer", g.loader(0, errDatabaseDown), staleIfError)
	receive(t, g.started, "the starter's loader to start")

	joiner := getOrLoadAsync(ctx, c, "answer", failingLoader)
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
	joined := make(chan struct{}, 1)
	c := shored.New[int](
		shored.WithClock(clock),
		shored.WithOnJoin(func() { joined <- struct{}{} }),
	)
	ttl := time.Minute
	staleIfError := shored.WithStaleIfError(time.Hour, 30*time.Second)
	g := newGate()

	err := c.Set(ctx, "answer", 42, shored.WithTTL(ttl), staleIfError)
	if err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(ttl + time.Nanosecond)

	starter := getOrLoadAsync(ctx, c, "answer", g.loader(0, errDatabaseDown))
	receive(t, g.started, "the starter's loader to start")

	joiner := getOrLoadAsync(ctx, c, "answer", failingLoader, staleIfError)
	receive(t, joined, "the joiner to attach to the run")
	close(g.release)

	if r := receive(t, starter, "the starter's result"); !errors.Is(r.err, errDatabaseDown) {
		t.Fatalf("starter without stale-if-error: got (%d, %v), want error %v", r.value, r.err, errDatabaseDown)
	}
	if r := receive(t, joiner, "the joiner's result"); r.err != nil || r.value != 42 {
		t.Fatalf("joiner with stale-if-error: got (%d, %v), want stale (42, nil)", r.value, r.err)
	}
}

func TestNegativeTimeoutFailsAtOnce(t *testing.T) {
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	g := newGate()
	defer close(g.release)

	caller := getOrLoadAsync(context.Background(), c, "answer", g.loader(42, nil), shored.WithTimeout(-time.Nanosecond))
	r := receive(t, caller, "GetOrLoad to return without the clock advancing")

	if !errors.Is(r.err, shored.ErrLoadTimeout) {
		t.Fatalf("GetOrLoad with a negative timeout: got (%d, %v), want error %v", r.value, r.err, shored.ErrLoadTimeout)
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

	caller := getOrLoadAsync(ctx, c, "answer", g.loader(7, nil), staleIfError, shored.WithFallbackAfter(-time.Nanosecond))
	r := receive(t, caller, "GetOrLoad to return without the clock advancing")

	if r.err != nil || r.value != 42 {
		t.Fatalf("GetOrLoad with a negative fallback delay: got (%d, %v), want stale (42, nil)", r.value, r.err)
	}
}

func TestNegativeTimeoutWinsOverPositiveFallbackAfter(t *testing.T) {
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

	caller := getOrLoadAsync(ctx, c, "answer", g.loader(7, nil), staleIfError,
		shored.WithFallbackAfter(100*time.Millisecond), shored.WithTimeout(-time.Nanosecond))
	r := receive(t, caller, "GetOrLoad to return without the clock advancing")

	if r.err != nil || r.value != 42 {
		t.Fatalf("GetOrLoad with a negative timeout and a positive fallback delay: got (%d, %v), want stale (42, nil)", r.value, r.err)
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

	caller := getOrLoadAsync(ctx, c, "answer", g.loader(7, nil), staleIfError,
		shored.WithFallbackAfter(0), shored.WithTimeout(0))
	receive(t, g.started, "the loader to start")
	close(g.release)
	r := receive(t, caller, "GetOrLoad to return the loader's value")

	if r.err != nil || r.value != 7 {
		t.Fatalf("GetOrLoad with zero timeouts: got (%d, %v), want the loader's (7, nil)", r.value, r.err)
	}
}

func TestCallerIsReleasedWhenLoadLifetimeEnds(t *testing.T) {
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	lifetime := time.Minute
	g := newGate()
	defer close(g.release)

	caller := getOrLoadAsync(context.Background(), c, "answer", g.loader(7, nil), shored.WithLoadLifetime(lifetime))
	waitForTimers(t, clock, 1)

	clock.Advance(lifetime)
	r := receive(t, caller, "GetOrLoad to return when the run's lifetime ends")

	if !errors.Is(r.err, shored.ErrLoadTimeout) {
		t.Fatalf("GetOrLoad on a run past its lifetime: got (%d, %v), want error %v", r.value, r.err, shored.ErrLoadTimeout)
	}
}

func TestNewRunStartsAfterStuckLoadLifetimeEnds(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	lifetime := time.Minute
	g := newGate()
	defer close(g.release)

	stuck := getOrLoadAsync(ctx, c, "answer", g.loader(7, nil), shored.WithLoadLifetime(lifetime))
	waitForTimers(t, clock, 1)
	clock.Advance(lifetime)
	receive(t, stuck, "the stuck run's caller to be released")

	v, err := c.GetOrLoad(ctx, "answer", func(ctx context.Context) (int, error) {
		return 42, nil
	})

	if err != nil || v != 42 {
		t.Fatalf("GetOrLoad after the stuck run's lifetime: got (%d, %v), want a new run's (42, nil)", v, err)
	}
}

func TestLateResultOfRunPastLifetimeIsDiscarded(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	finished := make(chan struct{}, 1)
	c := shored.New[int](
		shored.WithClock(clock),
		shored.WithOnFinish(func() { finished <- struct{}{} }),
	)
	lifetime := time.Minute
	g := newGate()

	stuck := getOrLoadAsync(ctx, c, "answer", g.loader(7, nil), shored.WithLoadLifetime(lifetime))
	waitForTimers(t, clock, 1)
	clock.Advance(lifetime)
	receive(t, stuck, "the stuck run's caller to be released")

	close(g.release)
	receive(t, finished, "the stuck loader to finish late")

	if v, ok, _ := c.Get(ctx, "answer"); ok {
		t.Fatalf("Get after the late result: got hit with value %d, want miss", v)
	}
}

func TestStuckRunFinishingLateKeepsNewerRunRegistered(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	joined := make(chan struct{}, 1)
	finished := make(chan struct{}, 1)
	c := shored.New[int](
		shored.WithClock(clock),
		shored.WithOnJoin(func() { joined <- struct{}{} }),
		shored.WithOnFinish(func() { finished <- struct{}{} }),
	)
	lifetime := time.Minute
	stuckGate := newGate()
	newerGate := newGate()

	stuck := getOrLoadAsync(ctx, c, "answer", stuckGate.loader(7, nil), shored.WithLoadLifetime(lifetime))
	waitForTimers(t, clock, 1)
	clock.Advance(lifetime)
	receive(t, stuck, "the stuck run's caller to be released")

	newer := getOrLoadAsync(ctx, c, "answer", newerGate.loader(42, nil))
	receive(t, newerGate.started, "the newer run's loader to start")
	close(stuckGate.release)
	receive(t, finished, "the stuck loader to finish late")

	third := getOrLoadAsync(ctx, c, "answer", func(ctx context.Context) (int, error) {
		t.Error("third loader called: the newer run was unregistered")
		return 0, nil
	})
	receive(t, joined, "the third caller to join the newer run")
	close(newerGate.release)

	for _, r := range []result{receive(t, newer, "the newer run's result"), receive(t, third, "the third caller's result")} {
		if r.err != nil || r.value != 42 {
			t.Errorf("GetOrLoad on the newer run: got (%d, %v), want (42, nil)", r.value, r.err)
		}
	}
}

func TestLoaderContextIsCancelledWhenLoadLifetimeEnds(t *testing.T) {
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	lifetime := time.Minute
	release := make(chan struct{})
	defer close(release)
	cancelled := make(chan error, 1)

	getOrLoadAsync(context.Background(), c, "answer", func(ctx context.Context) (int, error) {
		select {
		case <-ctx.Done():
			cancelled <- ctx.Err()
			return 0, ctx.Err()
		case <-release:
			return 7, nil
		}
	}, shored.WithLoadLifetime(lifetime))
	waitForTimers(t, clock, 1)

	clock.Advance(lifetime)

	if err := receive(t, cancelled, "the loader's context to be cancelled"); !errors.Is(err, context.Canceled) {
		t.Fatalf("loader context after the run's lifetime: got error %v, want %v", err, context.Canceled)
	}
}

func TestLoadLifetimeEndReturnsStaleFallback(t *testing.T) {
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

	caller := getOrLoadAsync(ctx, c, "answer", g.loader(7, nil), staleIfError, shored.WithLoadLifetime(lifetime))
	waitForTimers(t, clock, 1)
	clock.Advance(lifetime)
	r := receive(t, caller, "GetOrLoad to return when the run's lifetime ends")

	if r.err != nil || r.value != 42 {
		t.Fatalf("GetOrLoad with stale-if-error past the run's lifetime: got (%d, %v), want stale (42, nil)", r.value, r.err)
	}
}

func TestLoadLifetimeEndStoresStaleFallbackForRetryAfter(t *testing.T) {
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

	caller := getOrLoadAsync(ctx, c, "answer", g.loader(7, nil), staleIfError, shored.WithLoadLifetime(lifetime))
	waitForTimers(t, clock, 1)
	clock.Advance(lifetime)
	receive(t, caller, "GetOrLoad to return when the run's lifetime ends")

	calls := 0
	v, err := c.GetOrLoad(ctx, "answer", func(context.Context) (int, error) {
		calls++
		return 7, nil
	}, staleIfError)

	if err != nil || v != 42 || calls != 0 {
		t.Fatalf("GetOrLoad within retry-after of a run's lifetime end: got (%d, %v) after %d loader calls, want stale (42, nil) after 0", v, err, calls)
	}
}

func TestLoadLifetimeDefaultsToOneMinute(t *testing.T) {
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	g := newGate()
	defer close(g.release)

	caller := getOrLoadAsync(context.Background(), c, "answer", g.loader(7, nil))
	waitForTimers(t, clock, 1)
	clock.Advance(time.Minute)
	r := receive(t, caller, "GetOrLoad to return when the default lifetime ends")

	if !errors.Is(r.err, shored.ErrLoadTimeout) {
		t.Fatalf("GetOrLoad on a run past the default lifetime: got (%d, %v), want error %v", r.value, r.err, shored.ErrLoadTimeout)
	}
}

func TestDefaultLoadLifetimeGivenToNewReplacesBuiltInDefault(t *testing.T) {
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	lifetime := 30 * time.Second
	c := shored.New[int](shored.WithClock(clock), shored.WithDefaultLoadLifetime(lifetime))
	g := newGate()
	defer close(g.release)

	caller := getOrLoadAsync(context.Background(), c, "answer", g.loader(7, nil))
	waitForTimers(t, clock, 1)
	clock.Advance(lifetime)
	r := receive(t, caller, "GetOrLoad to return when the cache's default lifetime ends")

	if !errors.Is(r.err, shored.ErrLoadTimeout) {
		t.Fatalf("GetOrLoad on a run past the cache's default lifetime: got (%d, %v), want error %v", r.value, r.err, shored.ErrLoadTimeout)
	}
}

func TestZeroLoadLifetimeMeansNoLimit(t *testing.T) {
	cases := []struct {
		name      string
		cacheOpts []shored.Option
		callOpts  []shored.CallOption
	}{
		{name: "per call", callOpts: []shored.CallOption{shored.WithLoadLifetime(0)}},
		{name: "cache default", cacheOpts: []shored.Option{shored.WithDefaultLoadLifetime(0)}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
			c := shored.New[int](append([]shored.Option{shored.WithClock(clock)}, tc.cacheOpts...)...)
			g := newGate()

			caller := getOrLoadAsync(context.Background(), c, "answer", g.loader(7, nil), tc.callOpts...)
			receive(t, g.started, "the loader to start")
			if got := clock.Pending(); got != 0 {
				t.Errorf("pending timers with a zero lifetime: got %d, want 0", got)
			}
			close(g.release)

			if r := receive(t, caller, "GetOrLoad to return the loader's value"); r.err != nil || r.value != 7 {
				t.Fatalf("GetOrLoad with a zero lifetime: got (%d, %v), want the loader's (7, nil)", r.value, r.err)
			}
		})
	}
}

func TestNegativeLoadLifetimeEndsRunAtOnce(t *testing.T) {
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	g := newGate()
	defer close(g.release)

	caller := getOrLoadAsync(context.Background(), c, "answer", g.loader(7, nil), shored.WithLoadLifetime(-time.Nanosecond))
	r := receive(t, caller, "GetOrLoad to return without the clock advancing")

	if !errors.Is(r.err, shored.ErrLoadTimeout) {
		t.Fatalf("GetOrLoad with a negative lifetime: got (%d, %v), want error %v", r.value, r.err, shored.ErrLoadTimeout)
	}
}

// cancellableLoader returns a loader that waits for release or for its
// context to end, reporting the context's error on cancelled when it ends.
func TestSharedLoadCompletesBeforeLifetimeExpires(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	joined := make(chan struct{}, 1)
	c := shored.New[int](
		shored.WithClock(clock),
		shored.WithOnJoin(func() { joined <- struct{}{} }),
	)
	g := newGate()

	first := getOrLoadAsync(ctx, c, "answer", g.loader(42, nil))
	receive(t, g.started, "the shared loader to start")
	second := getOrLoadAsync(ctx, c, "answer", failingLoader)
	receive(t, joined, "the second caller to join")
	close(g.release)

	for _, caller := range []<-chan result{first, second} {
		if got := receive(t, caller, "the shared result"); got != (result{value: 42}) {
			t.Errorf("GetOrLoad = %+v, want the loaded value 42", got)
		}
	}
	if got, ok, err := c.Get(ctx, "answer"); got != 42 || !ok || err != nil {
		t.Errorf("Get = (%d, %t, %v), want (42, true, nil)", got, ok, err)
	}
}

func TestSharedLoadExpiresBeforeReplacement(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	joined := make(chan struct{}, 1)
	finished := make(chan struct{}, 2)
	c := shored.New[int](
		shored.WithClock(clock),
		shored.WithOnJoin(func() { joined <- struct{}{} }),
		shored.WithOnFinish(func() { finished <- struct{}{} }),
	)
	g := newGate()

	first := getOrLoadAsync(ctx, c, "answer", g.loader(7, nil), shored.WithLoadLifetime(time.Minute))
	receive(t, g.started, "the shared loader to start")
	second := getOrLoadAsync(ctx, c, "answer", failingLoader)
	receive(t, joined, "the second caller to join")
	clock.Advance(time.Minute)

	for _, caller := range []<-chan result{first, second} {
		if got := receive(t, caller, "the timeout result"); got != (result{err: shored.ErrLoadTimeout}) {
			t.Errorf("GetOrLoad = %+v, want ErrLoadTimeout", got)
		}
	}
	replacement := getOrLoadAsync(ctx, c, "answer", func(context.Context) (int, error) { return 42, nil })
	if got := receive(t, replacement, "the replacement result"); got != (result{value: 42}) {
		t.Errorf("GetOrLoad = %+v, want the replacement value 42", got)
	}
	receive(t, finished, "the replacement loader to finish")
	if got, ok, err := c.Get(ctx, "answer"); got != 42 || !ok || err != nil {
		t.Errorf("Get before the original loader returns = (%d, %t, %v), want (42, true, nil)", got, ok, err)
	}

	close(g.release)
	receive(t, finished, "the original loader to finish")
	if got, ok, err := c.Get(ctx, "answer"); got != 42 || !ok || err != nil {
		t.Errorf("Get after the original loader returns = (%d, %t, %v), want (42, true, nil)", got, ok, err)
	}
}

type gatedStopClock struct {
	*fakeclock.Clock
	stopping chan struct{}
	release  chan struct{}
}

func (c gatedStopClock) NewTimer(d time.Duration) shored.Timer {
	return gatedStopTimer{Timer: c.Clock.NewTimer(d), stopping: c.stopping, release: c.release}
}

type gatedStopTimer struct {
	shored.Timer
	stopping chan struct{}
	release  chan struct{}
}

func (t gatedStopTimer) Stop() {
	close(t.stopping)
	<-t.release
	t.Timer.Stop()
}

func checkSharedLoadDuringTimerCleanup(t *testing.T, waitUntilBlocked func()) {
	t.Helper()
	ctx := context.Background()
	clock := gatedStopClock{
		Clock:    fakeclock.New(time.Now()),
		stopping: make(chan struct{}),
		release:  make(chan struct{}),
	}
	joined := make(chan struct{}, 1)
	c := shored.New[int](
		shored.WithClock(clock),
		shored.WithOnJoin(func() { joined <- struct{}{} }),
	)
	g := newGate()
	first := getOrLoadAsync(ctx, c, "answer", g.loader(42, nil), shored.WithLoadLifetime(time.Minute), shored.WithTTL(time.Hour))
	receive(t, g.started, "the shared loader to start")
	second := getOrLoadAsync(ctx, c, "answer", failingLoader)
	receive(t, joined, "the second caller to join")
	close(g.release)
	receive(t, clock.stopping, "completion to begin stopping the lifetime timer")

	// Deliver expiration after completion has been selected, while it is
	// still finishing. Give all runnable goroutines a chance to act.
	clock.Advance(time.Minute)
	waitUntilBlocked()
	close(clock.release)
	for _, caller := range []<-chan result{first, second} {
		if got := receive(t, caller, "the shared result"); got != (result{value: 42}) {
			t.Errorf("GetOrLoad = (%d, %v), want (42, nil)", got.value, got.err)
		}
	}
	if got, ok, err := c.Get(ctx, "answer"); got != 42 || !ok || err != nil {
		t.Errorf("Get = (%d, %t, %v), want (42, true, nil)", got, ok, err)
	}
}

func TestLoadLifetimeEventWithAndWithoutWaiters(t *testing.T) {
	for _, name := range []string{"two waiters", "caller timed out"} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			clock := fakeclock.New(time.Time{})
			g := newGate()
			joined := make(chan struct{}, 1)
			finished := make(chan struct{}, 1)
			expired := make(chan string, 3)
			timeouts := make(chan string, 3)
			c := shored.New[int](shored.WithClock(clock), shored.WithSyncEvents(),
				shored.WithOnJoin(func() { joined <- struct{}{} }),
				shored.WithOnFinish(func() { finished <- struct{}{} }),
				shored.WithEvents(shored.Events{
					LoadLifetimeExpired: func(_ context.Context, key string) { expired <- key },
					LoadTimeout:         func(_ context.Context, key string) { timeouts <- key },
				}))
			opts := []shored.CallOption{shored.WithLoadLifetime(time.Minute)}
			if name == "caller timed out" {
				opts = append(opts, shored.WithTimeout(time.Second))
			}
			first := getOrLoadAsync(ctx, c, "answer", g.loader(42, nil), opts...)
			receive(t, g.started, "loader start")
			var waiting []<-chan result
			if name == "caller timed out" {
				waitForTimers(t, clock, 2)
				clock.Advance(time.Second)
				if got := receive(t, first, "caller timeout"); got.err != shored.ErrLoadTimeout {
					t.Fatalf("caller error = %v", got.err)
				}
				if key := receive(t, timeouts, "caller timeout event"); key != "answer" || len(expired) != 0 {
					t.Fatal("caller timeout reported the wrong key or a load expiration")
				}
			} else {
				second := getOrLoadAsync(ctx, c, "answer", failingLoader)
				receive(t, joined, "second waiter")
				waiting = append(waiting, first, second)
			}
			clock.Advance(time.Minute)
			if key := receive(t, expired, "load expiration"); key != "answer" {
				t.Fatalf("expiration key = %q", key)
			}
			for _, caller := range waiting {
				if got := receive(t, caller, "shared timeout"); got.err != shored.ErrLoadTimeout {
					t.Fatalf("shared error = %v", got.err)
				}
			}
			close(g.release)
			receive(t, finished, "late loader completion")
			if len(expired) != 0 || len(timeouts) != 0 {
				t.Fatal("unexpected additional expiration or caller timeout")
			}
		})
	}
}

func cancellableLoader(release <-chan struct{}, cancelled chan<- error) shored.Loader[int] {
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

func TestLoaderIsCancelledWhenOnlyCallerTimesOutWithCancelWhenAbandoned(t *testing.T) {
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	timeout := 100 * time.Millisecond
	release := make(chan struct{})
	defer close(release)
	cancelled := make(chan error, 1)

	caller := getOrLoadAsync(context.Background(), c, "answer", cancellableLoader(release, cancelled),
		shored.WithTimeout(timeout), shored.WithCancelWhenAbandoned())
	waitForTimers(t, clock, 2)
	clock.Advance(timeout)
	if r := receive(t, caller, "GetOrLoad to time out"); !errors.Is(r.err, shored.ErrLoadTimeout) {
		t.Fatalf("GetOrLoad past the timeout: got (%d, %v), want error %v", r.value, r.err, shored.ErrLoadTimeout)
	}

	if err := receive(t, cancelled, "the loader's context to be cancelled"); !errors.Is(err, context.Canceled) {
		t.Fatalf("loader context after its only caller left: got error %v, want %v", err, context.Canceled)
	}
}

func TestLoaderIsCancelledOnlyWhenLastCallerLeaves(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	joined := make(chan struct{}, 1)
	c := shored.New[int](
		shored.WithClock(clock),
		shored.WithOnJoin(func() { joined <- struct{}{} }),
	)
	starterTimeout := 100 * time.Millisecond
	joinerTimeout := 200 * time.Millisecond
	release := make(chan struct{})
	defer close(release)
	loaderCtx := make(chan context.Context, 1)

	starter := getOrLoadAsync(ctx, c, "answer", func(ctx context.Context) (int, error) {
		loaderCtx <- ctx
		<-release
		return 7, nil
	}, shored.WithTimeout(starterTimeout), shored.WithCancelWhenAbandoned())
	fctx := receive(t, loaderCtx, "the loader to start")
	joiner := getOrLoadAsync(ctx, c, "answer", failingLoader, shored.WithTimeout(joinerTimeout))
	receive(t, joined, "the joiner to attach to the run")
	waitForTimers(t, clock, 3)

	clock.Advance(starterTimeout)
	receive(t, starter, "the starter to time out")
	if err := fctx.Err(); err != nil {
		t.Fatalf("loader context after the starter left, with the joiner still waiting: got error %v, want nil", err)
	}

	clock.Advance(joinerTimeout - starterTimeout)
	receive(t, joiner, "the joiner to time out")
	if err := fctx.Err(); !errors.Is(err, context.Canceled) {
		t.Fatalf("loader context after the last caller left: got error %v, want %v", err, context.Canceled)
	}
}

func TestNewRunStartsAfterLastCallerLeftWithCancelWhenAbandoned(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	timeout := 100 * time.Millisecond
	g := newGate()
	defer close(g.release)

	caller := getOrLoadAsync(ctx, c, "answer", g.loader(7, nil),
		shored.WithTimeout(timeout), shored.WithCancelWhenAbandoned())
	waitForTimers(t, clock, 2)
	clock.Advance(timeout)
	receive(t, caller, "the only caller to time out")

	next := getOrLoadAsync(ctx, c, "answer", func(ctx context.Context) (int, error) {
		return 42, nil
	})

	if r := receive(t, next, "the next caller to get a new run's value"); r.err != nil || r.value != 42 {
		t.Fatalf("GetOrLoad after the last caller left: got (%d, %v), want a new run's (42, nil)", r.value, r.err)
	}
}

func TestLoaderIsCancelledWhenOnlyCallerContextEndsWithCancelWhenAbandoned(t *testing.T) {
	c := shored.New[int]()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	release := make(chan struct{})
	defer close(release)
	loaderCtx := make(chan context.Context, 1)

	caller := getOrLoadAsync(ctx, c, "answer", func(ctx context.Context) (int, error) {
		loaderCtx <- ctx
		<-release
		return 7, nil
	}, shored.WithCancelWhenAbandoned())
	fctx := receive(t, loaderCtx, "the loader to start")

	cancel()
	if r := receive(t, caller, "the caller to return"); !errors.Is(r.err, context.Canceled) {
		t.Fatalf("GetOrLoad after its context ended: got (%d, %v), want error %v", r.value, r.err, context.Canceled)
	}

	if err := fctx.Err(); !errors.Is(err, context.Canceled) {
		t.Fatalf("loader context after its only caller's context ended: got error %v, want %v", err, context.Canceled)
	}
}

func TestHitPastEagerThresholdReturnsCachedValueAndRefreshesInBackground(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	finished := make(chan struct{}, 1)
	c := shored.New[int](
		shored.WithClock(clock),
		shored.WithOnFinish(func() { finished <- struct{}{} }),
	)
	opts := []shored.CallOption{shored.WithTTL(10 * time.Minute), shored.WithRefreshAfter(0.8)}
	if err := c.Set(ctx, "answer", 1, opts...); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(9 * time.Minute)
	g := newGate()

	// The loader is still blocked: a hit that waited for it would time out here.
	res := receive(t, getOrLoadAsync(ctx, c, "answer", g.loader(2, nil), opts...), "the hit to return")

	if res.err != nil || res.value != 1 {
		t.Fatalf("GetOrLoad past the threshold: got (%d, %v), want the cached (1, nil)", res.value, res.err)
	}
	receive(t, g.started, "the refresh to start")
	close(g.release)
	receive(t, finished, "the refresh to finish")
	if v, ok, _ := c.Get(ctx, "answer"); !ok || v != 2 {
		t.Fatalf("Get after the refresh: got (%d, %t), want (2, true)", v, ok)
	}
}

func TestGetOrLoadStoresValueWithJitteredTTL(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock), shored.WithRand(func() float64 { return 0.5 }))

	// A draw of 0.5 with a fraction of 0.2 removes 10% of the TTL.
	loader := func(context.Context) (int, error) { return 42, nil }
	if _, err := c.GetOrLoad(ctx, "answer", loader, shored.WithTTL(10*time.Minute), shored.WithTTLJitter(0.2)); err != nil {
		t.Fatalf("GetOrLoad: unexpected error: %v", err)
	}
	jittered := 9 * time.Minute

	clock.Advance(jittered)
	if _, ok, _ := c.Get(ctx, "answer"); !ok {
		t.Fatalf("Get at exactly %v: got miss, want hit", jittered)
	}

	clock.Advance(time.Nanosecond)
	if v, ok, _ := c.Get(ctx, "answer"); ok {
		t.Fatalf("Get after %v: got hit with value %d, want miss", jittered, v)
	}
}

func TestEagerThresholdIsAFractionOfTheJitteredTTL(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	finished := make(chan struct{}, 1)
	c := shored.New[int](
		shored.WithClock(clock),
		shored.WithOnFinish(func() { finished <- struct{}{} }),
		shored.WithRand(func() float64 { return 0.5 }),
	)
	// The TTL is jittered down to 9 minutes, so the value is due after 80% of
	// that, 7m12s, rather than after 80% of the 10 minutes asked for.
	opts := []shored.CallOption{shored.WithTTL(10 * time.Minute), shored.WithTTLJitter(0.2), shored.WithRefreshAfter(0.8)}
	if err := c.Set(ctx, "answer", 1, opts...); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(7*time.Minute + 12*time.Second + time.Nanosecond)

	loader := func(context.Context) (int, error) { return 2, nil }
	if _, err := c.GetOrLoad(ctx, "answer", loader, opts...); err != nil {
		t.Fatalf("GetOrLoad: unexpected error: %v", err)
	}

	receive(t, finished, "the refresh to finish")
	if v, ok, _ := c.Get(ctx, "answer"); !ok || v != 2 {
		t.Fatalf("Get after the refresh: got (%d, %t), want (2, true)", v, ok)
	}
}

func TestHitAtEagerThresholdDoesNotRefresh(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	opts := []shored.CallOption{shored.WithTTL(10 * time.Minute), shored.WithRefreshAfter(0.8)}
	if err := c.Set(ctx, "answer", 1, opts...); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(8 * time.Minute)

	v, err := c.GetOrLoad(ctx, "answer", func(ctx context.Context) (int, error) {
		return 2, nil
	}, opts...)

	if err != nil || v != 1 {
		t.Fatalf("GetOrLoad at the threshold: got (%d, %v), want the cached (1, nil)", v, err)
	}
	// A run starts its lifetime timer before GetOrLoad returns.
	if n := clock.Pending(); n != 0 {
		t.Fatalf("GetOrLoad at the threshold started a refresh: %d timers pending, want 0", n)
	}
}

func TestDueHitWhileRefreshRunsStartsNoSecondRun(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	finished := make(chan struct{}, 1)
	c := shored.New[int](
		shored.WithClock(clock),
		shored.WithOnFinish(func() { finished <- struct{}{} }),
	)
	opts := []shored.CallOption{shored.WithTTL(10 * time.Minute), shored.WithRefreshAfter(0.8)}
	if err := c.Set(ctx, "answer", 1, opts...); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(9 * time.Minute)
	refreshing := newGate()
	defer func() {
		close(refreshing.release)
		receive(t, finished, "the refresh to finish")
	}()
	receive(t, getOrLoadAsync(ctx, c, "answer", refreshing.loader(2, nil), opts...), "the first hit to return")
	receive(t, refreshing.started, "the refresh to start")

	// The refresh is still blocked: a hit that joined it would time out here.
	res := receive(t, getOrLoadAsync(ctx, c, "answer", newGate().loader(3, nil), opts...), "the second hit to return")

	if res.err != nil || res.value != 1 {
		t.Fatalf("second GetOrLoad during the refresh: got (%d, %v), want the cached (1, nil)", res.value, res.err)
	}
	// Each run starts its lifetime timer before GetOrLoad returns.
	if n := clock.Pending(); n != 1 {
		t.Fatalf("second GetOrLoad during the refresh: %d timers pending, want 1, the running refresh's", n)
	}
}

func TestMissAfterExpiryJoinsRunningEagerRefresh(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	// No load lifetime, so the refresh outlives the value's expiry.
	joined := make(chan struct{}, 1)
	c := shored.New[int](
		shored.WithClock(clock),
		shored.WithDefaultLoadLifetime(0),
		shored.WithOnJoin(func() { joined <- struct{}{} }),
	)
	opts := []shored.CallOption{shored.WithTTL(10 * time.Minute), shored.WithRefreshAfter(0.8)}
	if err := c.Set(ctx, "answer", 1, opts...); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(9 * time.Minute)
	refreshing := newGate()
	receive(t, getOrLoadAsync(ctx, c, "answer", refreshing.loader(2, nil), opts...), "the hit to return")
	receive(t, refreshing.started, "the refresh to start")
	clock.Advance(2 * time.Minute)

	miss := getOrLoadAsync(ctx, c, "answer", func(ctx context.Context) (int, error) {
		return 3, nil
	}, opts...)
	receive(t, joined, "the miss to join the refresh")
	close(refreshing.release)
	res := receive(t, miss, "the miss to return")

	if res.err != nil || res.value != 2 {
		t.Fatalf("GetOrLoad after expiry: got (%d, %v), want the refresh's (2, nil)", res.value, res.err)
	}
}

func TestHitAfterFailedEagerRefreshDoesNotRefreshAgain(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	finished := make(chan struct{}, 1)
	c := shored.New[int](
		shored.WithClock(clock),
		shored.WithOnFinish(func() { finished <- struct{}{} }),
	)
	opts := []shored.CallOption{shored.WithTTL(10 * time.Minute), shored.WithRefreshAfter(0.8)}
	if err := c.Set(ctx, "answer", 1, opts...); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(9 * time.Minute)
	if _, err := c.GetOrLoad(ctx, "answer", failingLoader, opts...); err != nil {
		t.Fatalf("GetOrLoad past the threshold: unexpected error: %v", err)
	}
	receive(t, finished, "the failed refresh to finish")

	v, err := c.GetOrLoad(ctx, "answer", func(ctx context.Context) (int, error) {
		return 2, nil
	}, opts...)

	if err != nil || v != 1 {
		t.Fatalf("GetOrLoad after the failed refresh: got (%d, %v), want the cached (1, nil)", v, err)
	}
	// A run starts its lifetime timer before GetOrLoad returns.
	if n := clock.Pending(); n != 0 {
		t.Fatalf("GetOrLoad after the failed refresh started another: %d timers pending, want 0", n)
	}
}

func TestFailedEagerRefreshUnderStaleIfErrorKeepsExpiry(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	finished := make(chan struct{}, 1)
	c := shored.New[int](
		shored.WithClock(clock),
		shored.WithOnFinish(func() { finished <- struct{}{} }),
	)
	// A fallback stored at minute 9 would expire at 9:30, before the value's 10:00.
	opts := []shored.CallOption{
		shored.WithTTL(10 * time.Minute),
		shored.WithRefreshAfter(0.8),
		shored.WithStaleIfError(time.Hour, 30*time.Second),
	}
	if err := c.Set(ctx, "answer", 1, opts...); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(9 * time.Minute)
	if _, err := c.GetOrLoad(ctx, "answer", failingLoader, opts...); err != nil {
		t.Fatalf("GetOrLoad past the threshold: unexpected error: %v", err)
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
	// No load lifetime, so the refresh outlives the value's expiry.
	finished := make(chan struct{}, 1)
	c := shored.New[int](
		shored.WithClock(clock),
		shored.WithDefaultLoadLifetime(0),
		shored.WithOnFinish(func() { finished <- struct{}{} }),
	)
	opts := []shored.CallOption{
		shored.WithTTL(10 * time.Minute),
		shored.WithRefreshAfter(0.8),
		shored.WithStaleIfError(time.Hour, 30*time.Second),
	}
	if err := c.Set(ctx, "answer", 1, opts...); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(9 * time.Minute)
	refreshing := newGate()
	receive(t, getOrLoadAsync(ctx, c, "answer", refreshing.loader(0, errDatabaseDown), opts...), "the hit to return")
	receive(t, refreshing.started, "the refresh to start")
	clock.Advance(2 * time.Minute)
	close(refreshing.release)
	receive(t, finished, "the failed refresh to finish")

	v, err := c.GetOrLoad(ctx, "answer", func(ctx context.Context) (int, error) {
		return 2, nil
	}, opts...)

	if err != nil || v != 1 {
		t.Fatalf("GetOrLoad within the retry-after window after the failed refresh: got (%d, %v), want the fallback (1, nil)", v, err)
	}
}

func TestEagerRefreshCompletesWhenJoinedCallerLeavesWithCancelWhenAbandoned(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	// No load lifetime, so the refresh outlives the value's expiry.
	joined := make(chan struct{}, 1)
	finished := make(chan struct{}, 1)
	c := shored.New[int](
		shored.WithClock(clock),
		shored.WithDefaultLoadLifetime(0),
		shored.WithOnJoin(func() { joined <- struct{}{} }),
		shored.WithOnFinish(func() { finished <- struct{}{} }),
	)
	opts := []shored.CallOption{shored.WithTTL(10 * time.Minute), shored.WithRefreshAfter(0.8)}
	if err := c.Set(ctx, "answer", 1, opts...); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(9 * time.Minute)
	refreshing := newGate()
	hitOpts := append(opts, shored.WithCancelWhenAbandoned())
	receive(t, getOrLoadAsync(ctx, c, "answer", refreshing.loader(2, nil), hitOpts...), "the hit to return")
	receive(t, refreshing.started, "the refresh to start")
	clock.Advance(2 * time.Minute)
	missCtx, cancelMiss := context.WithCancel(ctx)
	miss := getOrLoadAsync(missCtx, c, "answer", failingLoader, opts...)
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
	finished := make(chan struct{}, 1)
	c := shored.New[int](
		shored.WithClock(clock),
		shored.WithOnFinish(func() { finished <- struct{}{} }),
	)
	lifetime := 30 * time.Second
	opts := []shored.CallOption{
		shored.WithTTL(10 * time.Minute),
		shored.WithRefreshAfter(0.8),
		shored.WithLoadLifetime(lifetime),
	}
	if err := c.Set(ctx, "answer", 1, opts...); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(9 * time.Minute)
	// The loader returns only once the run's lifetime cancels it.
	untilCancelled := func(ctx context.Context) (int, error) {
		<-ctx.Done()
		return 0, ctx.Err()
	}
	if _, err := c.GetOrLoad(ctx, "answer", untilCancelled, opts...); err != nil {
		t.Fatalf("GetOrLoad past the threshold: unexpected error: %v", err)
	}
	clock.Advance(lifetime)
	receive(t, finished, "the refresh to end")

	v, err := c.GetOrLoad(ctx, "answer", func(ctx context.Context) (int, error) {
		return 2, nil
	}, opts...)

	if err != nil || v != 1 {
		t.Fatalf("GetOrLoad after the refresh outlived its lifetime: got (%d, %v), want the cached (1, nil)", v, err)
	}
	// A run starts its lifetime timer before GetOrLoad returns.
	if n := clock.Pending(); n != 0 {
		t.Fatalf("GetOrLoad after the refresh outlived its lifetime started another: %d timers pending, want 0", n)
	}
}

func TestEagerRefreshByCallerWithoutOptionStoresValueThatIsNotEager(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	finished := make(chan struct{}, 1)
	c := shored.New[int](
		shored.WithClock(clock),
		shored.WithOnFinish(func() { finished <- struct{}{} }),
	)
	ttl := shored.WithTTL(10 * time.Minute)
	if err := c.Set(ctx, "answer", 1, ttl, shored.WithRefreshAfter(0.8)); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(9 * time.Minute)
	if _, err := c.GetOrLoad(ctx, "answer", func(ctx context.Context) (int, error) {
		return 2, nil
	}, ttl); err != nil {
		t.Fatalf("GetOrLoad past the threshold: unexpected error: %v", err)
	}
	receive(t, finished, "the refresh to finish")
	// The refreshed value lives until minute 19; with the option, it would be due from minute 17.
	clock.Advance(9 * time.Minute)

	v, err := c.GetOrLoad(ctx, "answer", func(ctx context.Context) (int, error) {
		return 3, nil
	}, ttl)

	if err != nil || v != 2 {
		t.Fatalf("GetOrLoad at minute 18: got (%d, %v), want the refreshed (2, nil)", v, err)
	}
	// A run starts its lifetime timer before GetOrLoad returns.
	if n := clock.Pending(); n != 0 {
		t.Fatalf("GetOrLoad at minute 18 refreshed a value stored without the option: %d timers pending, want 0", n)
	}
}

func TestNegativeEagerThresholdNeverRefreshes(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	opts := []shored.CallOption{shored.WithTTL(10 * time.Minute), shored.WithRefreshAfter(-0.5)}
	if err := c.Set(ctx, "answer", 1, opts...); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(time.Minute)

	v, err := c.GetOrLoad(ctx, "answer", func(ctx context.Context) (int, error) {
		return 2, nil
	}, opts...)

	if err != nil || v != 1 {
		t.Fatalf("GetOrLoad with a negative threshold: got (%d, %v), want the cached (1, nil)", v, err)
	}
	// A run starts its lifetime timer before GetOrLoad returns.
	if n := clock.Pending(); n != 0 {
		t.Fatalf("GetOrLoad with a negative threshold started a refresh: %d timers pending, want 0", n)
	}
}

func TestSetDuringEagerRefreshIsNotOverwrittenByIt(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	finished := make(chan struct{}, 1)
	c := shored.New[int](
		shored.WithClock(clock),
		shored.WithOnFinish(func() { finished <- struct{}{} }),
	)
	opts := []shored.CallOption{shored.WithTTL(10 * time.Minute), shored.WithRefreshAfter(0.8)}
	if err := c.Set(ctx, "answer", 1, opts...); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(9 * time.Minute)
	refreshing := newGate()
	receive(t, getOrLoadAsync(ctx, c, "answer", refreshing.loader(2, nil), opts...), "the hit to return")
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

func TestGetOrLoadHitDoesNotAllocate(t *testing.T) {
	ctx := context.Background()
	c := shored.New[int]()
	c.Set(ctx, "answer", 42)
	loader := func(context.Context) (int, error) { return 0, nil }

	allocs := testing.AllocsPerRun(100, func() {
		c.GetOrLoad(ctx, "answer", loader)
	})

	if allocs != 0 {
		t.Fatalf("GetOrLoad hit: got %v allocations, want 0", allocs)
	}
}

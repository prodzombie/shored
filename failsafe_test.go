package shored_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/prodzombie/shored"
	"github.com/prodzombie/shored/fakeclock"
)

var errDatabaseDown = errors.New("database down")

func failingFactory(ctx context.Context) (int, error) {
	return 0, errDatabaseDown
}

func TestFailSafeServesStaleValueWhenFactoryFails(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	duration := time.Minute
	failSafe := shored.WithFailSafe(time.Hour, 30*time.Second)

	if err := c.Set(ctx, "answer", 42, shored.WithDuration(duration), failSafe); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(duration + time.Nanosecond)

	v, err := c.GetOrSet(ctx, "answer", failingFactory, failSafe)

	if err != nil || v != 42 {
		t.Fatalf("GetOrSet with failing factory: got (%d, %v), want stale (42, nil)", v, err)
	}
}

func TestExpiredValueIsAFailSafeFallback(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	failSafe := shored.WithFailSafe(time.Hour, 30*time.Second)

	if err := c.Set(ctx, "answer", 42, failSafe); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	if err := c.Expire(ctx, "answer"); err != nil {
		t.Fatalf("Expire: unexpected error: %v", err)
	}

	called := false
	v, err := c.GetOrSet(ctx, "answer", func(ctx context.Context) (int, error) {
		called = true
		return 0, errDatabaseDown
	}, failSafe)

	if !called {
		t.Errorf("factory not called after Expire, want the value treated as expired")
	}
	if err != nil || v != 42 {
		t.Fatalf("GetOrSet after Expire with failing factory: got (%d, %v), want stale (42, nil)", v, err)
	}
}

func TestExpiredValueStoredWithoutFailSafeIsNotAFallback(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))

	if err := c.Set(ctx, "answer", 42); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	if err := c.Expire(ctx, "answer"); err != nil {
		t.Fatalf("Expire: unexpected error: %v", err)
	}

	v, err := c.GetOrSet(ctx, "answer", failingFactory, shored.WithFailSafe(time.Hour, 30*time.Second))

	if !errors.Is(err, errDatabaseDown) {
		t.Fatalf("GetOrSet after expiring a value stored without fail-safe: got (%d, %v), want error %v", v, err, errDatabaseDown)
	}
}

func TestFailSafeFallbackIsReusedForThrottleDuration(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	duration := time.Minute
	throttle := 30 * time.Second
	failSafe := shored.WithFailSafe(time.Hour, throttle)

	if err := c.Set(ctx, "answer", 42, shored.WithDuration(duration), failSafe); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(duration + time.Nanosecond)
	if v, err := c.GetOrSet(ctx, "answer", failingFactory, failSafe); err != nil || v != 42 {
		t.Fatalf("GetOrSet activating fail-safe: got (%d, %v), want stale (42, nil)", v, err)
	}

	clock.Advance(throttle)
	v, err := c.GetOrSet(ctx, "answer", func(ctx context.Context) (int, error) {
		t.Errorf("factory called %v after fail-safe activated, want the fallback reused", throttle)
		return 0, nil
	}, failSafe)
	if err != nil || v != 42 {
		t.Fatalf("GetOrSet within throttle: got (%d, %v), want (42, nil)", v, err)
	}

	clock.Advance(time.Nanosecond)
	v, err = c.GetOrSet(ctx, "answer", func(ctx context.Context) (int, error) {
		return 7, nil
	}, failSafe)
	if err != nil || v != 7 {
		t.Fatalf("GetOrSet after throttle: got (%d, %v), want fresh (7, nil)", v, err)
	}
}

func TestFailSafeActivationDoesNotExtendMaxDuration(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	duration := time.Minute
	maxDuration := time.Hour
	failSafe := shored.WithFailSafe(maxDuration, 30*time.Second)

	if err := c.Set(ctx, "answer", 42, shored.WithDuration(duration), failSafe); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(duration + time.Nanosecond)
	if v, err := c.GetOrSet(ctx, "answer", failingFactory, failSafe); err != nil || v != 42 {
		t.Fatalf("GetOrSet activating fail-safe: got (%d, %v), want stale (42, nil)", v, err)
	}

	clock.Advance(maxDuration - duration)
	v, err := c.GetOrSet(ctx, "answer", failingFactory, failSafe)

	if !errors.Is(err, errDatabaseDown) {
		t.Fatalf("GetOrSet past the original max duration: got (%d, %v), want error %v", v, err, errDatabaseDown)
	}
}

func TestThrottleWindowEndsWithMaxDuration(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	maxDuration := time.Hour
	failSafe := shored.WithFailSafe(maxDuration, 30*time.Second)

	if err := c.Set(ctx, "answer", 42, shored.WithDuration(time.Minute), failSafe); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(maxDuration - 10*time.Second)
	if v, err := c.GetOrSet(ctx, "answer", failingFactory, failSafe); err != nil || v != 42 {
		t.Fatalf("GetOrSet activating fail-safe: got (%d, %v), want stale (42, nil)", v, err)
	}

	clock.Advance(10*time.Second + time.Nanosecond)
	if v, ok, _ := c.Get(ctx, "answer"); ok {
		t.Fatalf("Get past the max duration inside the throttle window: got hit with value %d, want miss", v)
	}
}

func TestValueIsNotAFallbackAfterFailSafeMaxDuration(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	maxDuration := time.Hour
	failSafe := shored.WithFailSafe(maxDuration, 30*time.Second)

	if err := c.Set(ctx, "answer", 42, shored.WithDuration(time.Minute), failSafe); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(maxDuration + time.Nanosecond)

	v, err := c.GetOrSet(ctx, "answer", failingFactory, failSafe)

	if !errors.Is(err, errDatabaseDown) {
		t.Fatalf("GetOrSet after fail-safe max duration: got (%d, %v), want error %v", v, err, errDatabaseDown)
	}
}

func TestValueStoredWithoutFailSafeIsNotAFallback(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	duration := time.Minute

	if err := c.Set(ctx, "answer", 42, shored.WithDuration(duration)); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(duration + time.Nanosecond)

	v, err := c.GetOrSet(ctx, "answer", failingFactory, shored.WithFailSafe(time.Hour, 30*time.Second))

	if !errors.Is(err, errDatabaseDown) {
		t.Fatalf("GetOrSet with fail-safe on a value stored without it: got (%d, %v), want error %v", v, err, errDatabaseDown)
	}
}

func TestWithoutFailSafeOnCallFactoryErrorIsReturned(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	duration := time.Minute

	if err := c.Set(ctx, "answer", 42, shored.WithDuration(duration), shored.WithFailSafe(time.Hour, 30*time.Second)); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(duration + time.Nanosecond)

	v, err := c.GetOrSet(ctx, "answer", failingFactory)

	if !errors.Is(err, errDatabaseDown) {
		t.Fatalf("GetOrSet without fail-safe: got (%d, %v), want error %v", v, err, errDatabaseDown)
	}
}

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

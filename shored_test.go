package shored_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/prodzombie/shored"
	"github.com/prodzombie/shored/fakeclock"
)

func TestGetMissingKeyIsAMiss(t *testing.T) {
	c := shored.New[int]()

	v, ok, err := c.Get(context.Background(), "missing")

	if err != nil {
		t.Fatalf("Get: unexpected error: %v", err)
	}
	if ok {
		t.Fatalf("Get: got hit with value %d, want miss", v)
	}
}

func TestGetReturnsValueThatWasSet(t *testing.T) {
	ctx := context.Background()
	c := shored.New[int]()

	if err := c.Set(ctx, "answer", 42); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	v, ok, err := c.Get(ctx, "answer")

	if err != nil {
		t.Fatalf("Get: unexpected error: %v", err)
	}
	if !ok || v != 42 {
		t.Fatalf("Get: got (%d, %t), want (42, true)", v, ok)
	}
}

func TestValueExpiresAfterDefaultDuration(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))

	if err := c.Set(ctx, "answer", 42); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}

	duration := 30 * time.Second

	clock.Advance(duration)
	if _, ok, _ := c.Get(ctx, "answer"); !ok {
		t.Fatalf("Get at exactly %v: got miss, want hit", duration)
	}

	clock.Advance(time.Nanosecond)
	if v, ok, _ := c.Get(ctx, "answer"); ok {
		t.Fatalf("Get after %v: got hit with value %d, want miss", duration, v)
	}
}

func TestDurationGivenToSetOverridesDefault(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	duration := 5 * time.Minute

	if err := c.Set(ctx, "answer", 42, shored.WithDuration(duration)); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}

	clock.Advance(duration)
	if _, ok, _ := c.Get(ctx, "answer"); !ok {
		t.Fatalf("Get at exactly %v: got miss, want hit", duration)
	}

	clock.Advance(time.Nanosecond)
	if v, ok, _ := c.Get(ctx, "answer"); ok {
		t.Fatalf("Get after %v: got hit with value %d, want miss", duration, v)
	}
}

func TestDeletedValueIsAMiss(t *testing.T) {
	ctx := context.Background()
	c := shored.New[int]()

	if err := c.Set(ctx, "answer", 42); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	if err := c.Delete(ctx, "answer"); err != nil {
		t.Fatalf("Delete: unexpected error: %v", err)
	}

	if v, ok, _ := c.Get(ctx, "answer"); ok {
		t.Fatalf("Get after Delete: got hit with value %d, want miss", v)
	}
}

func TestExpiredValueIsAMiss(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))

	if err := c.Set(ctx, "answer", 42); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	if err := c.Expire(ctx, "answer"); err != nil {
		t.Fatalf("Expire: unexpected error: %v", err)
	}

	if v, ok, _ := c.Get(ctx, "answer"); ok {
		t.Fatalf("Get after Expire: got hit with value %d, want miss", v)
	}
}

func TestConcurrentUseIsSafe(t *testing.T) {
	ctx := context.Background()
	c := shored.New[int]()
	keys := []string{"a", "b", "c"}

	var wg sync.WaitGroup
	for i := range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			key := keys[i%len(keys)]
			_ = c.Set(ctx, key, i)
			_, _, _ = c.Get(ctx, key)
			_ = c.Delete(ctx, key)
		}()
	}
	wg.Wait()
}

func TestDefaultDurationGivenToNewReplacesBuiltInDefault(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	duration := 2 * time.Minute
	c := shored.New[int](shored.WithClock(clock), shored.WithDefaultDuration(duration))

	if err := c.Set(ctx, "answer", 42); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}

	clock.Advance(duration)
	if _, ok, _ := c.Get(ctx, "answer"); !ok {
		t.Fatalf("Get at exactly %v: got miss, want hit", duration)
	}

	clock.Advance(time.Nanosecond)
	if v, ok, _ := c.Get(ctx, "answer"); ok {
		t.Fatalf("Get after %v: got hit with value %d, want miss", duration, v)
	}
}

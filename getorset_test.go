package shored_test

import (
	"context"
	"errors"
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

func TestDurationGivenToGetOrSetAppliesToStoredValue(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	duration := 5 * time.Minute

	if _, err := c.GetOrSet(ctx, "answer", func(ctx context.Context) (int, error) {
		return 42, nil
	}, shored.WithDuration(duration)); err != nil {
		t.Fatalf("GetOrSet: unexpected error: %v", err)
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

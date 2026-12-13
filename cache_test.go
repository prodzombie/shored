package shored_test

import (
	"context"
	"fmt"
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

func TestValueExpiresAfterDefaultTTL(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))

	if err := c.Set(ctx, "answer", 42); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}

	ttl := 30 * time.Second

	clock.Advance(ttl)
	if _, ok, _ := c.Get(ctx, "answer"); !ok {
		t.Fatalf("Get at exactly %v: got miss, want hit", ttl)
	}

	clock.Advance(time.Nanosecond)
	if v, ok, _ := c.Get(ctx, "answer"); ok {
		t.Fatalf("Get after %v: got hit with value %d, want miss", ttl, v)
	}
}

func TestTTLGivenToSetOverridesDefault(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock))
	ttl := 5 * time.Minute

	if err := c.Set(ctx, "answer", 42, shored.WithTTL(ttl)); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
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

func TestDefaultTTLGivenToNewReplacesBuiltInDefault(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	ttl := 2 * time.Minute
	c := shored.New[int](shored.WithClock(clock), shored.WithDefaultTTL(ttl))

	if err := c.Set(ctx, "answer", 42); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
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

func TestDefaultTTLJitterCanBeOverriddenPerCall(t *testing.T) {
	ctx := context.Background()
	for _, tt := range []struct {
		name string
		opts []shored.CallOption
		want time.Duration
	}{
		{"default", nil, 9 * time.Minute},
		{"override", []shored.CallOption{shored.WithTTLJitter(0.4)}, 8 * time.Minute},
		{"disable", []shored.CallOption{shored.WithTTLJitter(0)}, 10 * time.Minute},
	} {
		t.Run(tt.name, func(t *testing.T) {
			clock := fakeclock.New(time.Unix(0, 0))
			c := shored.New[int](shored.WithClock(clock), shored.WithDefaultTTL(10*time.Minute),
				shored.WithRand(func() float64 { return 0.5 }), shored.WithDefaultTTLJitter(0.2))
			if err := c.Set(ctx, "set", 42, tt.opts...); err != nil {
				t.Fatal(err)
			}
			loader := func(context.Context) (int, error) { return 42, nil }
			if _, err := c.GetOrLoad(ctx, "loaded", loader, tt.opts...); err != nil {
				t.Fatal(err)
			}
			clock.Advance(tt.want)
			for _, key := range []string{"set", "loaded"} {
				if v, ok, err := c.Get(ctx, key); err != nil || !ok || v != 42 {
					t.Errorf("Get(%q) at %v = (%d, %t, %v), want 42", key, tt.want, v, ok, err)
				}
			}
			clock.Advance(time.Nanosecond)
			for _, key := range []string{"set", "loaded"} {
				if _, ok, err := c.Get(ctx, key); err != nil || ok {
					t.Errorf("Get(%q) after %v = (hit %t, %v), want miss", key, tt.want, ok, err)
				}
			}
		})
	}
}

func TestTTLJitterShortensTTLByFractionOfDraw(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock), shored.WithRand(func() float64 { return 0.5 }))

	// A draw of 0.5 with a fraction of 0.2 removes 10% of the TTL.
	if err := c.Set(ctx, "answer", 42, shored.WithTTL(10*time.Minute), shored.WithTTLJitter(0.2)); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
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

func TestTTLJitterOutsideZeroToOneIsIgnored(t *testing.T) {
	for _, fraction := range []float64{-0.5, 1, 1.5} {
		t.Run(fmt.Sprint(fraction), func(t *testing.T) {
			ctx := context.Background()
			clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
			c := shored.New[int](shored.WithClock(clock), shored.WithRand(func() float64 { return 0.5 }))

			ttl := 10 * time.Minute
			if err := c.Set(ctx, "answer", 42, shored.WithTTL(ttl), shored.WithTTLJitter(fraction)); err != nil {
				t.Fatalf("Set: unexpected error: %v", err)
			}

			clock.Advance(ttl)
			if _, ok, _ := c.Get(ctx, "answer"); !ok {
				t.Fatalf("Get at exactly %v: got miss, want hit", ttl)
			}

			clock.Advance(time.Nanosecond)
			if v, ok, _ := c.Get(ctx, "answer"); ok {
				t.Fatalf("Get after %v: got hit with value %d, want miss", ttl, v)
			}
		})
	}
}

func TestTTLJitterKeepsFullTTLWhenDrawIsZero(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := shored.New[int](shored.WithClock(clock), shored.WithRand(func() float64 { return 0 }))

	ttl := 10 * time.Minute
	if err := c.Set(ctx, "answer", 42, shored.WithTTL(ttl), shored.WithTTLJitter(0.2)); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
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

func TestSetWithoutOptionsDoesNotAllocate(t *testing.T) {
	ctx := context.Background()
	c := shored.New[int]()
	c.Set(ctx, "answer", 42)

	allocs := testing.AllocsPerRun(100, func() {
		c.Set(ctx, "answer", 42)
	})

	if allocs != 0 {
		t.Fatalf("Set without options: got %v allocations, want 0", allocs)
	}
}

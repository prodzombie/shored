package shored_test

import (
	"context"
	"testing"
	"time"

	"github.com/prodzombie/shored"
	"github.com/prodzombie/shored/fakeclock"
)

func TestGetOrLoadHitKeepsEntryRecent(t *testing.T) {
	ctx := context.Background()
	for _, tt := range []struct {
		name string
		age  time.Duration
	}{
		{"ordinary", 0},
		{"refresh", 20 * time.Second},
	} {
		t.Run(tt.name, func(t *testing.T) {
			clock := fakeclock.New(time.Unix(0, 0))
			c := shored.New[int](shored.WithCapacity(2), shored.WithClock(clock))
			g := newGate()
			defer func() { close(g.release); c.Close(); <-c.Done() }()
			if err := c.Set(ctx, "a", 1, shored.WithRefreshAfter(0.5)); err != nil {
				t.Fatal(err)
			}
			if err := c.Set(ctx, "b", 2); err != nil {
				t.Fatal(err)
			}
			clock.Advance(tt.age)
			if v, err := c.GetOrLoad(ctx, "a", g.loader(4, nil)); err != nil || v != 1 {
				t.Fatalf("GetOrLoad = (%d, %v), want 1", v, err)
			}
			if err := c.Set(ctx, "c", 3); err != nil {
				t.Fatal(err)
			}
			if v, ok, err := c.Get(ctx, "a"); err != nil || !ok || v != 1 {
				t.Fatalf("most recent key = (%d, %t, %v), want 1", v, ok, err)
			}
		})
	}
}

func TestSetAtCapacityEvictsLeastRecentlyUsed(t *testing.T) {
	ctx := context.Background()
	c := shored.New[int](shored.WithCapacity(2))
	set := func(key string, value int) {
		t.Helper()
		if err := c.Set(ctx, key, value); err != nil {
			t.Fatal(err)
		}
	}
	check := func(key string, want int, found bool) {
		t.Helper()
		if got, ok, err := c.Get(ctx, key); err != nil || ok != found || got != want {
			t.Fatalf("Get(%q) = (%d, %t, %v), want (%d, %t, nil)", key, got, ok, err, want, found)
		}
	}

	set("a", 1)
	set("b", 2)
	check("a", 1, true)
	set("c", 3)
	check("b", 0, false)
	check("a", 1, true)
	check("c", 3, true)

	set("a", 4)
	set("d", 5)
	check("c", 0, false)
	check("a", 4, true)
	if err := c.Delete(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	set("e", 6)
	check("d", 5, true)
	check("e", 6, true)
}

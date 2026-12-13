package shored_test

import (
	"context"
	"testing"

	"github.com/prodzombie/shored"
)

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

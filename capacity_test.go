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

func TestTinyLFUAdmission(t *testing.T) {
	ctx := context.Background()
	c, log, finished := newLoggedCache(shored.WithCapacity(1))
	if err := c.Set(ctx, "resident", 1); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		if _, ok, err := c.Get(ctx, "resident"); err != nil || !ok {
			t.Fatalf("Get resident = (hit %t, %v)", ok, err)
		}
	}
	for n := 1; n <= 4; n++ {
		v, err := c.GetOrLoad(ctx, "candidate", func(context.Context) (int, error) {
			return n, nil
		})
		if err != nil || v != n {
			t.Fatalf("request %d returned (%d, %v), want its load result", n, v, err)
		}
		receive(t, finished, "load events")
		if got := log.only("Set"); n < 4 && len(got) != 1 {
			t.Fatalf("request %d admitted too soon: %v", n, got)
		}
	}
	if got := log.only("Set"); len(got) != 2 || got[1] != "Set candidate" {
		t.Fatalf("Set events = %v, want only the initial write and the fourth load", got)
	}
	if v, ok, err := c.Get(ctx, "candidate"); err != nil || !ok || v != 4 {
		t.Fatalf("candidate = (%d, %t, %v), want 4", v, ok, err)
	}
	if _, ok, err := c.Get(ctx, "resident"); err != nil || ok {
		t.Fatalf("resident = (hit %t, %v), want miss", ok, err)
	}
}

func TestEvictionSupersedesRefresh(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Unix(0, 0))
	c, log, finished := newLoggedCache(shored.WithCapacity(1), shored.WithClock(clock))
	if err := c.Set(ctx, "old", 1, shored.WithRefreshAfter(0.5)); err != nil {
		t.Fatal(err)
	}
	g := newGate()
	clock.Advance(20 * time.Second)
	if v, err := c.GetOrLoad(ctx, "old", g.loader(2, nil)); err != nil || v != 1 {
		t.Fatalf("GetOrLoad = (%d, %v), want 1", v, err)
	}
	receive(t, g.started, "refresh to begin")
	if err := c.Set(ctx, "new", 3); err != nil {
		t.Fatal(err)
	}
	close(g.release)
	receive(t, finished, "refresh to finish")
	if v, ok, err := c.Get(ctx, "new"); err != nil || !ok || v != 3 {
		t.Fatalf("replacement after refresh = (%d, %t, %v), want 3", v, ok, err)
	}
	if got := log.only("Set"); len(got) != 2 {
		t.Fatalf("Set events = %v, want only old and new", got)
	}
}

func TestAdmissionReusesExpiredSlot(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name                           string
		age                            time.Duration
		expire, replace, wantAdmission bool
	}{
		{"at deadline", time.Second, false, false, false},
		{"past deadline", time.Second + time.Nanosecond, false, false, true},
		{"explicit expiration", 0, true, false, true},
		{"renewed", 2 * time.Second, false, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := fakeclock.New(time.Unix(0, 0))
			c := shored.New[int](shored.WithCapacity(2), shored.WithClock(clock))
			for _, key := range []string{"fresh", "hot"} {
				if err := c.Set(ctx, key, 1); err != nil {
					t.Fatal(err)
				}
				for range 3 {
					if _, ok, err := c.Get(ctx, key); err != nil || !ok {
						t.Fatalf("warm %s = (hit %t, %v)", key, ok, err)
					}
				}
			}
			if err := c.Set(ctx, "hot", 2, shored.WithTTL(time.Second)); err != nil {
				t.Fatal(err)
			}
			if tc.expire {
				if err := c.Expire(ctx, "hot"); err != nil {
					t.Fatal(err)
				}
			}
			if tc.replace {
				if err := c.Set(ctx, "hot", 3); err != nil {
					t.Fatal(err)
				}
			}
			clock.Advance(tc.age)
			if _, err := c.GetOrLoad(ctx, "new", func(context.Context) (int, error) { return 4, nil }); err != nil {
				t.Fatal(err)
			}
			if _, ok, err := c.Get(ctx, "new"); err != nil || ok != tc.wantAdmission {
				t.Errorf("new = (hit %t, %v), want hit %t", ok, err, tc.wantAdmission)
			}
			if _, ok, err := c.Get(ctx, "fresh"); err != nil || !ok {
				t.Errorf("fresh key = (hit %t, %v), want hit", ok, err)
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

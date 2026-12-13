package shored_test

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/prodzombie/shored"
	"github.com/prodzombie/shored/fakeclock"
)

func TestFailedProbabilisticRefreshStopsRetrying(t *testing.T) {
	ctx := context.Background()
	for _, delay := range []time.Duration{0, 2 * time.Second} {
		t.Run(delay.String(), func(t *testing.T) {
			clock := fakeclock.New(time.Unix(0, 0))
			c, log, finished := newLoggedCache(shored.WithClock(clock),
				shored.WithRand(func() float64 { return 0.1 }))
			stale := shored.WithStaleIfError(time.Minute, time.Second)
			loader := func(context.Context) (int, error) {
				clock.Advance(time.Second)
				return 1, nil
			}
			if _, err := c.GetOrLoad(ctx, "k", loader, stale, shored.WithTTL(10*time.Second), shored.WithProbabilisticRefresh(1)); err != nil {
				t.Fatal(err)
			}
			receive(t, finished, "first load")
			clock.Advance(9 * time.Second)
			fail := func(context.Context) (int, error) {
				clock.Advance(delay)
				return 0, errDatabaseDown
			}
			if v, err := c.GetOrLoad(ctx, "k", fail, stale); err != nil || v != 1 {
				t.Fatalf("refresh hit = (%d, %v), want 1", v, err)
			}
			receive(t, finished, "failed refresh")
			if v, err := c.GetOrLoad(ctx, "k", failingLoader); err != nil || v != 1 {
				t.Fatalf("next hit = (%d, %v), want 1", v, err)
			}
			if got := log.only("Refresh"); len(got) != 1 {
				t.Errorf("refreshes = %v, want exactly one", got)
			}
		})
	}
}

func TestProbabilisticRefreshRequiresFiniteCost(t *testing.T) {
	ctx := context.Background()
	for _, tt := range []struct {
		name string
		beta float64
		cost time.Duration
	}{
		{"instant", 1, 0},
		{"disabled", 0, time.Second},
		{"negative", -1, time.Second},
		{"NaN", math.NaN(), time.Second},
		{"infinite", math.Inf(1), time.Second},
		{"overflow", math.MaxFloat64, time.Second},
	} {
		t.Run(tt.name, func(t *testing.T) {
			clock := fakeclock.New(time.Unix(0, 0))
			c := shored.New[int](shored.WithClock(clock), shored.WithRand(func() float64 {
				t.Error("drew a random number without a usable load cost")
				return 0
			}))
			defer func() { c.Close(); <-c.Done() }()
			if err := c.Set(ctx, "set", 1, shored.WithProbabilisticRefresh(1)); err != nil {
				t.Fatal(err)
			}
			loader := func(context.Context) (int, error) {
				clock.Advance(tt.cost)
				return 1, nil
			}
			if _, err := c.GetOrLoad(ctx, "loaded", loader, shored.WithProbabilisticRefresh(tt.beta)); err != nil {
				t.Fatal(err)
			}
			for _, key := range []string{"set", "loaded"} {
				if v, err := c.GetOrLoad(ctx, key, failingLoader); err != nil || v != 1 {
					t.Errorf("GetOrLoad(%q) = (%d, %v), want 1", key, v, err)
				}
			}
		})
	}
}

func TestProbabilisticRefreshAcceptance(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Unix(0, 0))
	draws := []float64{0.5, 0.5, 0.25}
	c, log, finished := newLoggedCache(shored.WithClock(clock), shored.WithDefaultTTL(10*time.Second),
		shored.WithDefaultTTLJitter(0.4), shored.WithRand(func() float64 {
			d := draws[0]
			draws = draws[1:]
			return d
		}))
	defer c.Close()
	_, err := c.GetOrLoad(ctx, "k", func(context.Context) (int, error) {
		clock.Advance(time.Second)
		return 1, nil
	}, shored.WithProbabilisticRefresh(1))
	if err != nil {
		t.Fatal(err)
	}
	receive(t, finished, "initial load")
	// The draw shortened ten seconds to eight. After seven seconds,
	// exp(-1) is between the remaining draws. Without jitter exp(-3)
	// would select neither.
	clock.Advance(7 * time.Second)
	if _, ok, err := c.Get(ctx, "k"); err != nil || !ok || len(draws) != 2 {
		t.Fatalf("Get = (hit %t, %v), draws left %d", ok, err, len(draws))
	}
	started, canceled, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	refresh := func(ctx context.Context) (int, error) {
		close(started)
		<-ctx.Done()
		close(canceled)
		<-release
		return 0, ctx.Err()
	}
	for want := range 2 {
		if got := receive(t, getOrLoadAsync(ctx, c, "k", refresh), "hit"); got.err != nil || got.value != 1 {
			t.Fatalf("GetOrLoad = %+v, want 1", got)
		}
		if got := len(log.only("Refresh")); got != want {
			t.Fatalf("refreshes = %d, want %d", got, want)
		}
	}
	receive(t, started, "selected refresh")
	c.Close()
	receive(t, canceled, "shutdown cancellation")
	select {
	case <-c.Done():
		t.Fatal("shutdown completed before the refresh returned")
	default:
	}
	close(release)
	receive(t, c.Done(), "shutdown completion")
}

func TestProbabilisticRefreshNearExpiry(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Unix(0, 0))
	draws := 0
	c, log, finished := newLoggedCache(shored.WithClock(clock), shored.WithRand(func() float64 {
		draws++
		return 0.5
	}))
	loader := func(context.Context) (int, error) {
		clock.Advance(2 * time.Second)
		return 1, nil
	}
	if _, err := c.GetOrLoad(ctx, "k", loader, shored.WithTTL(10*time.Second), shored.WithProbabilisticRefresh(2)); err != nil {
		t.Fatal(err)
	}
	receive(t, finished, "first load")
	g := newGate()
	hit := func() {
		t.Helper()
		got := receive(t, getOrLoadAsync(ctx, c, "k", g.loader(2, nil)), "fresh hit")
		if got.err != nil || got.value != 1 {
			t.Fatalf("GetOrLoad = %+v, want the original value", got)
		}
	}

	// exp(-3/4) < 0.5 < exp(-2/4).
	clock.Advance(7 * time.Second)
	hit()
	if got := log.only("Refresh"); len(got) != 0 {
		t.Fatal("refreshed with three seconds remaining")
	}
	clock.Advance(time.Second)
	hit()
	receive(t, g.started, "refresh with two seconds remaining")
	hit()
	if got := log.only("Refresh"); len(got) != 1 || draws != 3 {
		t.Fatalf("refreshes %v, draws %d, want one refresh and one draw per hit", got, draws)
	}
	close(g.release)
	receive(t, finished, "refresh completion")
	if v, ok, err := c.Get(ctx, "k"); err != nil || !ok || v != 2 {
		t.Fatalf("after refresh = (%d, %t, %v), want 2", v, ok, err)
	}
}

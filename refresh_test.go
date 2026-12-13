package shored_test

import (
	"context"
	"testing"
	"time"

	"github.com/prodzombie/shored"
	"github.com/prodzombie/shored/fakeclock"
)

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

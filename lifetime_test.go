package shored_test

import (
	"context"
	"testing"
	"time"

	"github.com/prodzombie/shored"
	"github.com/prodzombie/shored/fakeclock"
)

func TestSharedLoadCompletesBeforeLifetimeExpires(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	joined := make(chan struct{}, 1)
	c := shored.New[int](
		shored.WithClock(clock),
		shored.WithOnJoin(func() { joined <- struct{}{} }),
	)
	g := newGate()

	first := getOrLoadAsync(ctx, c, "answer", g.loader(42, nil))
	receive(t, g.started, "the shared loader to start")
	second := getOrLoadAsync(ctx, c, "answer", failingLoader)
	receive(t, joined, "the second caller to join")
	close(g.release)

	for _, caller := range []<-chan result{first, second} {
		if got := receive(t, caller, "the shared result"); got != (result{value: 42}) {
			t.Errorf("GetOrLoad = %+v, want the loaded value 42", got)
		}
	}
	if got, ok, err := c.Get(ctx, "answer"); got != 42 || !ok || err != nil {
		t.Errorf("Get = (%d, %t, %v), want (42, true, nil)", got, ok, err)
	}
}

//go:build go1.25

package shored_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prodzombie/shored"
	"github.com/prodzombie/shored/fakeclock"
)

type gatedStopClock struct {
	*fakeclock.Clock
	stopping chan struct{}
	release  chan struct{}
}

func (c gatedStopClock) NewTimer(d time.Duration) shored.Timer {
	return gatedStopTimer{Timer: c.Clock.NewTimer(d), stopping: c.stopping, release: c.release}
}

type gatedStopTimer struct {
	shored.Timer
	stopping chan struct{}
	release  chan struct{}
}

func (t gatedStopTimer) Stop() {
	close(t.stopping)
	<-t.release
	t.Timer.Stop()
}

func TestSharedLoadKeepsCompletedOutcomeDuringTimerCleanup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		clock := gatedStopClock{
			Clock:    fakeclock.New(time.Now()),
			stopping: make(chan struct{}),
			release:  make(chan struct{}),
		}
		joined := make(chan struct{}, 1)
		c := shored.New[int](
			shored.WithClock(clock),
			shored.WithOnJoin(func() { joined <- struct{}{} }),
		)
		g := newGate()
		first := getOrLoadAsync(ctx, c, "answer", g.loader(42, nil), shored.WithLoadLifetime(time.Minute), shored.WithTTL(time.Hour))
		receive(t, g.started, "the shared loader to start")
		second := getOrLoadAsync(ctx, c, "answer", failingLoader)
		receive(t, joined, "the second caller to join")
		close(g.release)
		receive(t, clock.stopping, "completion to begin stopping the lifetime timer")

		// Deliver expiration after completion has been selected, while it is
		// still finishing. Give all runnable goroutines a chance to act.
		clock.Advance(time.Minute)
		synctest.Wait()
		close(clock.release)
		for _, caller := range []<-chan result{first, second} {
			if got := receive(t, caller, "the shared result"); got != (result{value: 42}) {
				t.Errorf("GetOrLoad = (%d, %v), want (42, nil)", got.value, got.err)
			}
		}
		if got, ok, err := c.Get(ctx, "answer"); got != 42 || !ok || err != nil {
			t.Errorf("Get = (%d, %t, %v), want (42, true, nil)", got, ok, err)
		}
	})
}

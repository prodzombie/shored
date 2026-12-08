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

func TestSharedLoadExpiresBeforeReplacement(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	joined := make(chan struct{}, 1)
	finished := make(chan struct{}, 2)
	c := shored.New[int](
		shored.WithClock(clock),
		shored.WithOnJoin(func() { joined <- struct{}{} }),
		shored.WithOnFinish(func() { finished <- struct{}{} }),
	)
	g := newGate()

	first := getOrLoadAsync(ctx, c, "answer", g.loader(7, nil), shored.WithLoadLifetime(time.Minute))
	receive(t, g.started, "the shared loader to start")
	second := getOrLoadAsync(ctx, c, "answer", failingLoader)
	receive(t, joined, "the second caller to join")
	clock.Advance(time.Minute)

	for _, caller := range []<-chan result{first, second} {
		if got := receive(t, caller, "the timeout result"); got != (result{err: shored.ErrLoadTimeout}) {
			t.Errorf("GetOrLoad = %+v, want ErrLoadTimeout", got)
		}
	}
	replacement := getOrLoadAsync(ctx, c, "answer", func(context.Context) (int, error) { return 42, nil })
	if got := receive(t, replacement, "the replacement result"); got != (result{value: 42}) {
		t.Errorf("GetOrLoad = %+v, want the replacement value 42", got)
	}
	receive(t, finished, "the replacement loader to finish")
	if got, ok, err := c.Get(ctx, "answer"); got != 42 || !ok || err != nil {
		t.Errorf("Get before the original loader returns = (%d, %t, %v), want (42, true, nil)", got, ok, err)
	}

	close(g.release)
	receive(t, finished, "the original loader to finish")
	if got, ok, err := c.Get(ctx, "answer"); got != 42 || !ok || err != nil {
		t.Errorf("Get after the original loader returns = (%d, %t, %v), want (42, true, nil)", got, ok, err)
	}
}

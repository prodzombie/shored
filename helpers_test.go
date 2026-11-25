package shored_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/prodzombie/shored"
	"github.com/prodzombie/shored/fakeclock"
)

type result struct {
	value int
	err   error
}

// getOrLoadAsync calls GetOrLoad on its own goroutine and delivers the result,
// so a test can act while the call is still waiting.
func getOrLoadAsync(ctx context.Context, c *shored.Cache[int], key string, loader shored.Loader[int], opts ...shored.CallOption) <-chan result {
	ch := make(chan result, 1)
	go func() {
		v, err := c.GetOrLoad(ctx, key, loader, opts...)
		ch <- result{v, err}
	}()
	return ch
}

// gate holds a loader until the test releases it.
type gate struct {
	started chan struct{} // closed when the loader begins
	release chan struct{} // closed by the test to let the loader return
	once    sync.Once
}

func newGate() *gate {
	return &gate{started: make(chan struct{}), release: make(chan struct{})}
}

// loader returns a loader that signals started, waits for release, then
// returns v and err.
func (g *gate) loader(v int, err error) shored.Loader[int] {
	return func(ctx context.Context) (int, error) {
		g.once.Do(func() { close(g.started) })
		<-g.release
		return v, err
	}
}

// receive returns the next value from ch, failing the test if none arrives in
// time. The timeout only matters when the test is already failing: it turns a
// hang into a failure.
func receive[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for %s", what)
		panic("unreachable")
	}
}

var errDatabaseDown = errors.New("database down")

func failingLoader(ctx context.Context) (int, error) {
	return 0, errDatabaseDown
}

// waitForTimers waits until n timers are pending on clock, failing the test
// instead of hanging if they never appear.
func waitForTimers(t *testing.T, clock *fakeclock.Clock, n int) {
	t.Helper()
	pending := make(chan struct{})
	go func() {
		clock.WaitForTimers(n)
		close(pending)
	}()
	receive(t, pending, "the caller to start its timer")
}

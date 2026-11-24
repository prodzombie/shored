package shored_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/prodzombie/shored/fakeclock"
)

type result struct {
	value int
	err   error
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

func failingFactory(ctx context.Context) (int, error) {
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

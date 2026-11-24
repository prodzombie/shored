package shored_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prodzombie/shored"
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

func TestConcurrentMissesShareOneFactoryRun(t *testing.T) {
	ctx := context.Background()
	c := shored.New[int]()
	joined := make(chan struct{}, 1)
	shored.OnJoin(c, func() { joined <- struct{}{} })

	var calls atomic.Int32
	started := make(chan struct{})
	release := make(chan struct{})

	first := make(chan result, 1)
	go func() {
		v, err := c.GetOrSet(ctx, "answer", func(ctx context.Context) (int, error) {
			calls.Add(1)
			close(started)
			<-release
			return 42, nil
		})
		first <- result{v, err}
	}()
	receive(t, started, "the first factory to start")

	second := make(chan result, 1)
	go func() {
		v, err := c.GetOrSet(ctx, "answer", func(ctx context.Context) (int, error) {
			calls.Add(1)
			return 0, nil
		})
		second <- result{v, err}
	}()
	receive(t, joined, "the second caller to join the running factory")
	close(release)

	for _, r := range []result{receive(t, first, "the first result"), receive(t, second, "the second result")} {
		if r.err != nil || r.value != 42 {
			t.Errorf("GetOrSet: got (%d, %v), want (42, nil)", r.value, r.err)
		}
	}
	if n := calls.Load(); n != 1 {
		t.Errorf("factory calls: got %d, want 1", n)
	}
}

func TestPanickingFactoryReturnsErrorAndNextCallRetries(t *testing.T) {
	ctx := context.Background()
	c := shored.New[int]()

	_, err := c.GetOrSet(ctx, "answer", func(ctx context.Context) (int, error) {
		panic("boom")
	})
	if err == nil || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("GetOrSet with panicking factory: got error %v, want one mentioning %q", err, "boom")
	}

	v, err := c.GetOrSet(ctx, "answer", func(ctx context.Context) (int, error) {
		return 42, nil
	})
	if err != nil || v != 42 {
		t.Fatalf("GetOrSet after panic: got (%d, %v), want (42, nil)", v, err)
	}
}

type traceIDKey struct{}

func TestFactoryContextKeepsCallerValuesButNotCancellation(t *testing.T) {
	c := shored.New[int]()
	ctx, cancel := context.WithCancel(context.WithValue(context.Background(), traceIDKey{}, "trace-1"))
	defer cancel()

	type observation struct {
		err     error
		traceID any
	}
	started := make(chan struct{})
	release := make(chan struct{})
	observed := make(chan observation, 1)

	caller := make(chan result, 1)
	go func() {
		v, err := c.GetOrSet(ctx, "answer", func(ctx context.Context) (int, error) {
			close(started)
			<-release
			observed <- observation{err: ctx.Err(), traceID: ctx.Value(traceIDKey{})}
			return 42, nil
		})
		caller <- result{v, err}
	}()
	receive(t, started, "the factory to start")

	cancel()
	receive(t, caller, "the cancelled caller to return")
	close(release)

	o := receive(t, observed, "the factory to report its context")
	if o.err != nil {
		t.Errorf("factory context: got error %v after the caller was cancelled, want nil", o.err)
	}
	if o.traceID != "trace-1" {
		t.Errorf("factory context value: got %v, want %q", o.traceID, "trace-1")
	}
}

func TestCancelledCallerReturnsWhileFactoryFinishesAndCaches(t *testing.T) {
	c := shored.New[int]()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	started := make(chan struct{})
	release := make(chan struct{})

	caller := make(chan result, 1)
	go func() {
		v, err := c.GetOrSet(ctx, "answer", func(ctx context.Context) (int, error) {
			close(started)
			<-release
			return 42, nil
		})
		caller <- result{v, err}
	}()
	receive(t, started, "the factory to start")

	cancel()
	r := receive(t, caller, "the cancelled caller to return")
	if !errors.Is(r.err, context.Canceled) {
		t.Fatalf("GetOrSet after cancel: got error %v, want %v", r.err, context.Canceled)
	}

	close(release)
	v, err := c.GetOrSet(context.Background(), "answer", func(ctx context.Context) (int, error) {
		t.Error("follow-up factory called: the abandoned run's value was not cached")
		return 0, nil
	})
	if err != nil || v != 42 {
		t.Fatalf("follow-up GetOrSet: got (%d, %v), want (42, nil)", v, err)
	}
}

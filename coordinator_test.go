package shored

import (
	"context"
	"testing"
	"time"
)

type readyLifetime struct{ expired <-chan time.Time }

func (t readyLifetime) C() <-chan time.Time { return t.expired }
func (t readyLifetime) Stop()               {}

func TestStartLoaderReturnsChannelBeforeLoaderCompletes(t *testing.T) {
	c := New[int]()
	r, ctx := newRun[int](context.Background(), "answer", c.resolve(nil))
	release := make(chan struct{})
	started := make(chan struct{})
	launched := make(chan (<-chan loadResult[int]), 1)
	go func() {
		launched <- c.startLoader(ctx, r, func(context.Context) (int, error) {
			close(started)
			<-release
			return 42, nil
		})
	}()

	var completed <-chan loadResult[int]
	select {
	case completed = <-launched:
	case <-time.After(time.Second):
		close(release)
		t.Fatal("startLoader did not return while the loader was blocked")
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		close(release)
		t.Fatal("startLoader did not launch the loader")
	}
	close(release)
	select {
	case got := <-completed:
		if got.value != 42 || got.err != nil {
			t.Errorf("loader completion = (%d, %v), want (42, nil)", got.value, got.err)
		}
	case <-time.After(time.Second):
		t.Fatal("the loader did not send its result")
	}
}

func TestSharedLoadWithCompletionAndExpirationReady(t *testing.T) {
	ctx := context.Background()
	joined := make(chan struct{})
	c := New[int](WithOnJoin(func() { close(joined) }))
	r, loaderCtx := newRun[int](ctx, "answer", c.resolve(nil))
	c.table.acquire(c.clock.Now(), r, 1)

	type outcome struct {
		value int
		err   error
	}
	first := make(chan outcome, 1)
	go func() {
		v, err := c.await(ctx, r, r.cfg)
		first <- outcome{v, err}
	}()
	second := make(chan outcome, 1)
	go func() {
		v, err := c.GetOrLoad(ctx, "answer", func(context.Context) (int, error) {
			t.Error("the second caller started another loader")
			return 0, nil
		})
		second <- outcome{v, err}
	}()
	select {
	case <-joined:
	case <-time.After(time.Second):
		t.Fatal("the second caller did not join the shared load")
	}

	completed := make(chan loadResult[int], 1)
	completed <- loadResult[int]{value: 42}
	expired := make(chan time.Time, 1)
	expired <- c.clock.Now()
	c.coordinate(loaderCtx, r, completed, readyLifetime{expired})

	receive := func(ch <-chan outcome) outcome {
		t.Helper()
		select {
		case got := <-ch:
			return got
		case <-time.After(time.Second):
			t.Fatal("the shared load did not release a caller")
			return outcome{}
		}
	}
	got := receive(first)
	if other := receive(second); got != other {
		t.Errorf("the callers disagree: first %+v, second %+v", got, other)
	}
	v, ok, err := c.Get(ctx, "answer")
	switch got {
	case outcome{value: 42}:
		if v != 42 || !ok || err != nil {
			t.Errorf("successful load: Get = (%d, %t, %v), want (42, true, nil)", v, ok, err)
		}
	case outcome{err: ErrLoadTimeout}:
		if v != 0 || ok || err != nil {
			t.Errorf("expired load: Get = (%d, %t, %v), want (0, false, nil)", v, ok, err)
		}
	default:
		t.Errorf("GetOrLoad = %+v, want the loaded value 42 or ErrLoadTimeout", got)
	}
}

func TestLoadLifetimeEventFollowsSelectedOutcome(t *testing.T) {
	for _, tc := range []struct {
		name               string
		completed, expired bool
	}{
		{"completion", true, false},
		{"expiration", false, true},
		{"both ready", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			type requestKey struct{}
			ctx := context.WithValue(context.Background(), requestKey{}, "starter")
			events := 0
			c := New[int](WithSyncEvents(), WithEvents(Events{
				LoadLifetimeExpired: func(got context.Context, key string) {
					events++
					if key != "answer" || got.Value(requestKey{}) != "starter" || got.Err() != nil {
						t.Errorf("expiration event: key %q, starter %v, error %v", key, got.Value(requestKey{}), got.Err())
					}
				},
			}))
			r, loaderCtx := newRun[int](ctx, "answer", c.resolve(nil))
			c.table.acquire(c.clock.Now(), r, 1)
			completed := make(chan loadResult[int], 1)
			if tc.completed {
				completed <- loadResult[int]{value: 42}
			}
			expired := make(chan time.Time, 1)
			if tc.expired {
				expired <- c.clock.Now()
			}
			c.coordinate(loaderCtx, r, completed, readyLifetime{expired})
			want := 0
			if r.result.err == ErrLoadTimeout {
				want = 1
			}
			if events != want {
				t.Errorf("run error %v: got %d expiration events, want %d", r.result.err, events, want)
			}
		})
	}
}

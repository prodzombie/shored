package shored_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/prodzombie/shored"
	"github.com/prodzombie/shored/fakeclock"
)

func TestGetReportsHit(t *testing.T) {
	ctx := context.Background()
	hits := make(chan string, 1)
	c := shored.New[int](shored.WithEvents(shored.Events{
		Hit: func(ctx context.Context, key string) { hits <- key },
	}))

	if err := c.Set(ctx, "answer", 42); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	if _, _, err := c.Get(ctx, "answer"); err != nil {
		t.Fatalf("Get: unexpected error: %v", err)
	}

	if key := receive(t, hits, "the Hit event"); key != "answer" {
		t.Fatalf("Hit: got key %q, want %q", key, "answer")
	}
}

func TestGetReportsMissForExpiredValue(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	misses := make(chan string, 1)
	c := shored.New[int](shored.WithClock(clock), shored.WithEvents(shored.Events{
		Miss: func(ctx context.Context, key string) { misses <- key },
	}))

	if err := c.Set(ctx, "answer", 42, shored.WithTTL(time.Second)); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(time.Second + time.Nanosecond)
	if _, _, err := c.Get(ctx, "answer"); err != nil {
		t.Fatalf("Get: unexpected error: %v", err)
	}

	if key := receive(t, misses, "the Miss event"); key != "answer" {
		t.Fatalf("Miss: got key %q, want %q", key, "answer")
	}
}

func TestGetDoesNotWaitForEventHandlers(t *testing.T) {
	ctx := context.Background()
	release := make(chan struct{})
	defer close(release)
	block := func(ctx context.Context, key string) { <-release }
	c := shored.New[int](shored.WithEvents(shored.Events{Hit: block, Miss: block}))

	if err := c.Set(ctx, "answer", 42); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}

	for _, key := range []string{"answer", "missing"} {
		returned := make(chan struct{})
		go func() {
			c.Get(ctx, key)
			close(returned)
		}()
		receive(t, returned, "Get("+key+") to return while its handler is still running")
	}
}

type requestIDKey struct{}

func TestEventHandlerGetsCallerValuesButNotItsCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.WithValue(context.Background(), requestIDKey{}, "req-1"))
	release := make(chan struct{})
	seen := make(chan context.Context, 1)
	c := shored.New[int](shored.WithEvents(shored.Events{
		Hit: func(ctx context.Context, key string) {
			<-release // look at ctx only once the caller has cancelled it
			seen <- ctx
		},
	}))

	if err := c.Set(ctx, "answer", 42); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	if _, _, err := c.Get(ctx, "answer"); err != nil {
		t.Fatalf("Get: unexpected error: %v", err)
	}
	cancel()
	close(release)

	got := receive(t, seen, "the Hit event")
	if id := got.Value(requestIDKey{}); id != "req-1" {
		t.Errorf("handler ctx value: got %v, want %q", id, "req-1")
	}
	if err := got.Err(); err != nil {
		t.Errorf("handler ctx: got error %v after the caller cancelled, want none", err)
	}
}

func TestPanickingEventHandlerDoesNotCrash(t *testing.T) {
	ctx := context.Background()
	done := make(chan struct{})
	c := shored.New[int](
		shored.WithEvents(shored.Events{
			Hit: func(ctx context.Context, key string) { panic("handler bug") },
		}),
		shored.WithOnEventDone(func() { close(done) }),
	)

	if err := c.Set(ctx, "answer", 42); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	if _, _, err := c.Get(ctx, "answer"); err != nil {
		t.Fatalf("Get: unexpected error: %v", err)
	}

	receive(t, done, "the panicking Hit handler to be dealt with")
}

func TestSyncEventsMakeGetWaitForItsHandler(t *testing.T) {
	ctx := context.Background()
	started := make(chan struct{})
	release := make(chan struct{})
	c := shored.New[int](shored.WithSyncEvents(), shored.WithEvents(shored.Events{
		Hit: func(ctx context.Context, key string) {
			close(started)
			<-release
		},
	}))

	if err := c.Set(ctx, "answer", 42); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	returned := make(chan struct{})
	go func() {
		c.Get(ctx, "answer")
		close(returned)
	}()

	receive(t, started, "the Hit handler to start")
	// Get cannot return early when sync, so waiting never fails correct code;
	// an async Get returns within microseconds, well inside the wait.
	select {
	case <-returned:
		t.Fatal("Get returned while its Hit handler was still running")
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	receive(t, returned, "Get to return once its Hit handler finished")
}

func TestPanickingSyncEventHandlerDoesNotBreakGet(t *testing.T) {
	ctx := context.Background()
	c := shored.New[int](shored.WithSyncEvents(), shored.WithEvents(shored.Events{
		Hit: func(ctx context.Context, key string) { panic("handler bug") },
	}))

	if err := c.Set(ctx, "answer", 42); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	v, ok, err := c.Get(ctx, "answer")

	if err != nil || !ok || v != 42 {
		t.Fatalf("Get: got (%d, %t, %v), want (42, true, <nil>)", v, ok, err)
	}
}

func TestSyncEventHandlerCanWriteToTheCache(t *testing.T) {
	ctx := context.Background()
	var c *shored.Cache[int]
	// The handler writes, not reads: a read could share a read lock still
	// held by Get, so only a write shows an event fired under the lock.
	c = shored.New[int](shored.WithSyncEvents(), shored.WithEvents(shored.Events{
		Hit: func(ctx context.Context, key string) { c.Set(ctx, "other", 1) },
	}))

	if err := c.Set(ctx, "answer", 42); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	returned := make(chan struct{})
	go func() {
		c.Get(ctx, "answer")
		close(returned)
	}()

	receive(t, returned, "Get to return after its Hit handler wrote to the cache")
}

func TestSetReportsSet(t *testing.T) {
	ctx := context.Background()
	sets := make(chan string, 1)
	c := shored.New[int](shored.WithEvents(shored.Events{
		Set: func(ctx context.Context, key string) { sets <- key },
	}))

	if err := c.Set(ctx, "answer", 42); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}

	if key := receive(t, sets, "the Set event"); key != "answer" {
		t.Fatalf("Set event: got key %q, want %q", key, "answer")
	}
}

func TestDeleteReportsDeleteEvenForMissingKey(t *testing.T) {
	ctx := context.Background()
	deletes := make(chan string, 1)
	c := shored.New[int](shored.WithEvents(shored.Events{
		Delete: func(ctx context.Context, key string) { deletes <- key },
	}))

	if err := c.Delete(ctx, "missing"); err != nil {
		t.Fatalf("Delete: unexpected error: %v", err)
	}

	if key := receive(t, deletes, "the Delete event"); key != "missing" {
		t.Fatalf("Delete event: got key %q, want %q", key, "missing")
	}
}

func TestExpireReportsExpireEvenForMissingKey(t *testing.T) {
	ctx := context.Background()
	expires := make(chan string, 1)
	c := shored.New[int](shored.WithEvents(shored.Events{
		Expire: func(ctx context.Context, key string) { expires <- key },
	}))

	if err := c.Expire(ctx, "missing"); err != nil {
		t.Fatalf("Expire: unexpected error: %v", err)
	}

	if key := receive(t, expires, "the Expire event"); key != "missing" {
		t.Fatalf("Expire event: got key %q, want %q", key, "missing")
	}
}

func TestGetOrLoadReportsHit(t *testing.T) {
	ctx := context.Background()
	hits := make(chan string, 1)
	c := shored.New[int](shored.WithEvents(shored.Events{
		Hit: func(ctx context.Context, key string) { hits <- key },
	}))

	if err := c.Set(ctx, "answer", 42); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	if _, err := c.GetOrLoad(ctx, "answer", func(ctx context.Context) (int, error) {
		t.Error("loader called on a hit")
		return 0, nil
	}); err != nil {
		t.Fatalf("GetOrLoad: unexpected error: %v", err)
	}

	if key := receive(t, hits, "the Hit event"); key != "answer" {
		t.Fatalf("Hit: got key %q, want %q", key, "answer")
	}
}

func TestGetOrLoadReportsMissForStarterAndJoiner(t *testing.T) {
	ctx := context.Background()
	misses := make(chan string, 2)
	joined := make(chan struct{}, 1)
	c := shored.New[int](
		shored.WithEvents(shored.Events{
			Miss: func(ctx context.Context, key string) { misses <- key },
		}),
		shored.WithOnJoin(func() { joined <- struct{}{} }),
	)
	g := newGate()

	starter := getOrLoadAsync(ctx, c, "answer", g.loader(7, nil))
	receive(t, g.started, "the loader to start")
	joiner := getOrLoadAsync(ctx, c, "answer", failingLoader)
	receive(t, joined, "the joiner to attach to the run")
	close(g.release)
	receive(t, starter, "the starter's result")
	receive(t, joiner, "the joiner's result")

	for _, who := range []string{"first", "second"} {
		if key := receive(t, misses, "the "+who+" Miss event"); key != "answer" {
			t.Fatalf("Miss: got key %q, want %q", key, "answer")
		}
	}
}

func TestGetOrLoadReportsHitThatStartsEagerRefresh(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	hits := make(chan string, 1)
	finished := make(chan struct{}, 1)
	c := shored.New[int](
		shored.WithClock(clock),
		shored.WithEvents(shored.Events{
			Hit: func(ctx context.Context, key string) { hits <- key },
		}),
		shored.WithOnFinish(func() { finished <- struct{}{} }),
	)
	opts := []shored.CallOption{shored.WithTTL(10 * time.Minute), shored.WithRefreshAfter(0.8)}
	if err := c.Set(ctx, "answer", 1, opts...); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(9 * time.Minute)
	g := newGate()

	if _, err := c.GetOrLoad(ctx, "answer", g.loader(2, nil), opts...); err != nil {
		t.Fatalf("GetOrLoad: unexpected error: %v", err)
	}
	receive(t, g.started, "the refresh to start")

	if key := receive(t, hits, "the Hit event"); key != "answer" {
		t.Fatalf("Hit: got key %q, want %q", key, "answer")
	}
	close(g.release)
	receive(t, finished, "the refresh to finish")
}

func TestGetOrLoadReportsLoadSuccess(t *testing.T) {
	ctx := context.Background()
	successes := make(chan string, 1)
	c := shored.New[int](shored.WithEvents(shored.Events{
		LoadSuccess: func(ctx context.Context, key string) { successes <- key },
	}))

	if _, err := c.GetOrLoad(ctx, "answer", func(ctx context.Context) (int, error) {
		return 7, nil
	}); err != nil {
		t.Fatalf("GetOrLoad: unexpected error: %v", err)
	}

	if key := receive(t, successes, "the LoadSuccess event"); key != "answer" {
		t.Fatalf("LoadSuccess: got key %q, want %q", key, "answer")
	}
}

func TestGetOrLoadReportsStoredValueAsSet(t *testing.T) {
	ctx := context.Background()
	sets := make(chan string, 1)
	c := shored.New[int](shored.WithEvents(shored.Events{
		Set: func(ctx context.Context, key string) { sets <- key },
	}))

	if _, err := c.GetOrLoad(ctx, "answer", func(ctx context.Context) (int, error) {
		return 7, nil
	}); err != nil {
		t.Fatalf("GetOrLoad: unexpected error: %v", err)
	}

	if key := receive(t, sets, "the Set event"); key != "answer" {
		t.Fatalf("Set event: got key %q, want %q", key, "answer")
	}
}

func TestGetOrLoadReportsNoSetForDiscardedValue(t *testing.T) {
	ctx := context.Background()
	c, log, finished := newLoggedCache()
	g := newGate()

	caller := getOrLoadAsync(ctx, c, "answer", g.loader(7, nil))
	receive(t, g.started, "the loader to start")
	if err := c.Delete(ctx, "answer"); err != nil {
		t.Fatalf("Delete: unexpected error: %v", err)
	}
	close(g.release)
	receive(t, caller, "the caller's result")
	receive(t, finished, "the run to finish")

	if got, want := log.only("LoadSuccess", "Set"), []string{"LoadSuccess answer"}; !slices.Equal(got, want) {
		t.Fatalf("events of a load whose value was discarded: got %q, want %q", got, want)
	}
}

func TestGetOrLoadReportsBackgroundLoadSuccessAfterCallersLeft(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c, log, finished := newLoggedCache(shored.WithClock(clock))
	timeout := 100 * time.Millisecond
	g := newGate()

	caller := getOrLoadAsync(ctx, c, "answer", g.loader(7, nil), shored.WithTimeout(timeout))
	waitForTimers(t, clock, 2)
	clock.Advance(timeout)
	receive(t, caller, "the caller to time out")
	close(g.release)
	receive(t, finished, "the run to finish")

	got := log.only("LoadSuccess", "BackgroundLoadSuccess")
	if want := []string{"BackgroundLoadSuccess answer"}; !slices.Equal(got, want) {
		t.Fatalf("success events of a load nobody was waiting for: got %q, want %q", got, want)
	}
}

func TestGetOrLoadReportsEagerRefreshAsBackgroundLoadSuccess(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c, log, finished := newLoggedCache(shored.WithClock(clock))
	opts := []shored.CallOption{shored.WithTTL(10 * time.Minute), shored.WithRefreshAfter(0.8)}
	if err := c.Set(ctx, "answer", 1, opts...); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(9 * time.Minute)
	g := newGate()

	if _, err := c.GetOrLoad(ctx, "answer", g.loader(2, nil), opts...); err != nil {
		t.Fatalf("GetOrLoad: unexpected error: %v", err)
	}
	close(g.release)
	receive(t, finished, "the refresh to finish")

	got := log.only("LoadSuccess", "BackgroundLoadSuccess")
	if want := []string{"BackgroundLoadSuccess answer"}; !slices.Equal(got, want) {
		t.Fatalf("success events of an eager refresh: got %q, want %q", got, want)
	}
}

// loadFailure is what a LoadError or BackgroundLoadError handler received.
type loadFailure struct {
	key string
	err error
}

func TestGetOrLoadReportsLoadErrorWithItsError(t *testing.T) {
	ctx := context.Background()
	failures := make(chan loadFailure, 1)
	c := shored.New[int](shored.WithEvents(shored.Events{
		LoadError: func(ctx context.Context, key string, err error) { failures <- loadFailure{key, err} },
	}))

	if _, err := c.GetOrLoad(ctx, "answer", failingLoader); !errors.Is(err, errDatabaseDown) {
		t.Fatalf("GetOrLoad: got error %v, want %v", err, errDatabaseDown)
	}

	got := receive(t, failures, "the LoadError event")
	if got.key != "answer" || !errors.Is(got.err, errDatabaseDown) {
		t.Fatalf("LoadError: got (%q, %v), want (%q, %v)", got.key, got.err, "answer", errDatabaseDown)
	}
}

func TestGetOrLoadReportsBackgroundLoadErrorAfterCallersLeft(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c, log, finished := newLoggedCache(shored.WithClock(clock))
	timeout := 100 * time.Millisecond
	g := newGate()

	caller := getOrLoadAsync(ctx, c, "answer", g.loader(0, errDatabaseDown), shored.WithTimeout(timeout))
	waitForTimers(t, clock, 2)
	clock.Advance(timeout)
	receive(t, caller, "the caller to time out")
	close(g.release)
	receive(t, finished, "the run to finish")

	got := log.only("LoadError", "BackgroundLoadError")
	if want := []string{"BackgroundLoadError answer: database down"}; !slices.Equal(got, want) {
		t.Fatalf("error events of a load nobody was waiting for: got %q, want %q", got, want)
	}
}

func TestGetOrLoadReportsRefreshOnlyForHitThatStartsIt(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c, log, finished := newLoggedCache(shored.WithClock(clock))
	opts := []shored.CallOption{shored.WithTTL(10 * time.Minute), shored.WithRefreshAfter(0.8)}
	if err := c.Set(ctx, "answer", 1, opts...); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	g := newGate()

	clock.Advance(time.Minute)
	if _, err := c.GetOrLoad(ctx, "answer", g.loader(2, nil), opts...); err != nil {
		t.Fatalf("GetOrLoad before the refresh threshold: unexpected error: %v", err)
	}
	clock.Advance(8 * time.Minute)
	if _, err := c.GetOrLoad(ctx, "answer", g.loader(2, nil), opts...); err != nil {
		t.Fatalf("GetOrLoad past the refresh threshold: unexpected error: %v", err)
	}
	close(g.release)
	receive(t, finished, "the refresh to finish")

	if got, want := log.only("Refresh"), []string{"Refresh answer"}; !slices.Equal(got, want) {
		t.Fatalf("refresh events of a hit before and a hit past the threshold: got %q, want %q", got, want)
	}
}

func TestGetOrLoadReportsNoRefreshForHitDuringRunningRefresh(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c, log, finished := newLoggedCache(shored.WithClock(clock))
	opts := []shored.CallOption{shored.WithTTL(10 * time.Minute), shored.WithRefreshAfter(0.8)}
	if err := c.Set(ctx, "answer", 1, opts...); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(9 * time.Minute)
	g := newGate()

	for _, which := range []string{"starting", "during"} {
		if _, err := c.GetOrLoad(ctx, "answer", g.loader(2, nil), opts...); err != nil {
			t.Fatalf("GetOrLoad %s the refresh: unexpected error: %v", which, err)
		}
	}
	close(g.release)
	receive(t, finished, "the refresh to finish")

	if got, want := log.only("Refresh"), []string{"Refresh answer"}; !slices.Equal(got, want) {
		t.Fatalf("refresh events of a hit starting the refresh and one during it: got %q, want %q", got, want)
	}
}

func TestGetOrLoadReportsLoadTimeoutWithOrWithoutFallback(t *testing.T) {
	timeout := 100 * time.Millisecond
	staleIfError := shored.WithStaleIfError(time.Hour, 30*time.Second)
	cases := []struct {
		name     string
		callOpts []shored.CallOption
	}{
		{name: "timeout without fallback", callOpts: []shored.CallOption{shored.WithTimeout(timeout)}},
		{name: "fallback after", callOpts: []shored.CallOption{staleIfError, shored.WithFallbackAfter(timeout)}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
			c, log, _ := newLoggedCache(shored.WithClock(clock))
			g := newGate()
			defer close(g.release)
			// Both cases find the same expired value, so they differ only in
			// their options: without stale-if-error it is a plain miss.
			ttl := time.Minute
			if err := c.Set(ctx, "answer", 42, shored.WithTTL(ttl), staleIfError); err != nil {
				t.Fatalf("Set: unexpected error: %v", err)
			}
			clock.Advance(ttl + time.Nanosecond)

			caller := getOrLoadAsync(ctx, c, "answer", g.loader(7, nil), tc.callOpts...)
			waitForTimers(t, clock, 2)
			clock.Advance(timeout)
			receive(t, caller, "the caller to time out")

			if got, want := log.only("LoadTimeout"), []string{"LoadTimeout answer"}; !slices.Equal(got, want) {
				t.Fatalf("timeout events: got %q, want %q", got, want)
			}
		})
	}
}

func TestGetOrLoadReportsStaleIfErrorForEachCallerServedStale(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	joined := make(chan struct{}, 1)
	c, log, _ := newLoggedCache(
		shored.WithClock(clock),
		shored.WithOnJoin(func() { joined <- struct{}{} }),
	)
	staleIfError := shored.WithStaleIfError(time.Hour, 30*time.Second)
	ttl := time.Minute
	if err := c.Set(ctx, "answer", 42, shored.WithTTL(ttl), staleIfError); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(ttl + time.Nanosecond)
	g := newGate()

	// Only the joiner asks for stale-if-error: a per-run event would follow
	// the starter's options and report nothing.
	starter := getOrLoadAsync(ctx, c, "answer", g.loader(0, errDatabaseDown))
	receive(t, g.started, "the loader to start")
	joiner := getOrLoadAsync(ctx, c, "answer", failingLoader, staleIfError)
	receive(t, joined, "the joiner to attach to the run")
	close(g.release)

	if r := receive(t, starter, "the starter's result"); !errors.Is(r.err, errDatabaseDown) {
		t.Fatalf("starter without stale-if-error: got (%d, %v), want error %v", r.value, r.err, errDatabaseDown)
	}
	if r := receive(t, joiner, "the joiner's result"); r.err != nil || r.value != 42 {
		t.Fatalf("joiner with stale-if-error: got (%d, %v), want stale (42, nil)", r.value, r.err)
	}
	if got, want := log.only("StaleIfError"), []string{"StaleIfError answer"}; !slices.Equal(got, want) {
		t.Fatalf("stale-if-error events: got %q, want %q", got, want)
	}
}

func TestGetOrLoadReportsStaleIfErrorAfterFallbackDelay(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c, log, _ := newLoggedCache(shored.WithClock(clock))
	staleIfError := shored.WithStaleIfError(time.Hour, 30*time.Second)
	ttl := time.Minute
	if err := c.Set(ctx, "answer", 42, shored.WithTTL(ttl), staleIfError); err != nil {
		t.Fatalf("Set: unexpected error: %v", err)
	}
	clock.Advance(ttl + time.Nanosecond)
	fallbackAfter := 100 * time.Millisecond
	g := newGate()
	defer close(g.release)

	caller := getOrLoadAsync(ctx, c, "answer", g.loader(7, nil), staleIfError, shored.WithFallbackAfter(fallbackAfter))
	waitForTimers(t, clock, 2)
	clock.Advance(fallbackAfter)

	if r := receive(t, caller, "the caller to fall back"); r.err != nil || r.value != 42 {
		t.Fatalf("GetOrLoad past the fallback delay: got (%d, %v), want stale (42, nil)", r.value, r.err)
	}
	got := log.only("Miss", "LoadTimeout", "StaleIfError")
	if want := []string{"Miss answer", "LoadTimeout answer", "StaleIfError answer"}; !slices.Equal(got, want) {
		t.Fatalf("events of a caller falling back after its delay: got %q, want %q", got, want)
	}
}

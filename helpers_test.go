package shored_test

import (
	"context"
	"errors"
	"slices"
	"strings"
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

// eventLog records every event a cache reports, as log lines in the order they
// were reported. It is safe for concurrent use: sync handlers run both on the
// caller's goroutine and on the loader's.
type eventLog struct {
	mu    sync.Mutex
	lines []string
}

// events returns handlers that record every event in l, as "Kind key", or
// "Kind key: err" for events that carry an error.
func (l *eventLog) events() shored.Events {
	record := func(kind string) func(context.Context, string) {
		return func(ctx context.Context, key string) { l.add(kind + " " + key) }
	}
	recordError := func(kind string) func(context.Context, string, error) {
		return func(ctx context.Context, key string, err error) { l.add(kind + " " + key + ": " + err.Error()) }
	}
	return shored.Events{
		Hit:                   record("Hit"),
		Miss:                  record("Miss"),
		Set:                   record("Set"),
		Delete:                record("Delete"),
		Expire:                record("Expire"),
		LoadSuccess:           record("LoadSuccess"),
		BackgroundLoadSuccess: record("BackgroundLoadSuccess"),
		LoadError:             recordError("LoadError"),
		BackgroundLoadError:   recordError("BackgroundLoadError"),
		Refresh:               record("Refresh"),
		LoadTimeout:           record("LoadTimeout"),
		StaleIfError:          record("StaleIfError"),
	}
}

func (l *eventLog) add(line string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, line)
}

// only returns the lines of the given kinds, in the order they were recorded.
// Events reported from different goroutines may arrive in either order, so a
// test compares only the kinds whose order it controls.
func (l *eventLog) only(kinds ...string) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var lines []string
	for _, line := range l.lines {
		kind, _, _ := strings.Cut(line, " ")
		if slices.Contains(kinds, kind) {
			lines = append(lines, line)
		}
	}
	return lines
}

// newLoggedCache returns a cache that reports every event to a new log on the
// goroutine that causes it, and a channel that receives when a load finishes.
// Sync events are reported before the load finishes, so by then the log holds
// every event the load caused: a missing one will never come.
func newLoggedCache(opts ...shored.Option) (*shored.Cache[int], *eventLog, <-chan struct{}) {
	log := &eventLog{}
	finished := make(chan struct{}, 1)
	c := shored.New[int](append(opts,
		shored.WithSyncEvents(),
		shored.WithEvents(log.events()),
		shored.WithOnFinish(func() { finished <- struct{}{} }),
	)...)
	return c, log, finished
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

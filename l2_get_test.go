//go:build go1.25

package shored_test

import (
	"context"
	"runtime"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prodzombie/shored"
)

type getResult struct {
	value int
	ok    bool
	err   error
}

func asyncGet(ctx context.Context, c *shored.Cache[int], key string) <-chan getResult {
	result := make(chan getResult, 1)
	go func() {
		v, ok, err := c.Get(ctx, key)
		result <- getResult{v, ok, err}
	}()
	return result
}

func TestConcurrentGetSharesLookup(t *testing.T) {
	for _, want := range []getResult{{value: 42, ok: true}, {}} {
		synctest.Test(t, func(t *testing.T) {
			ctx := t.Context()
			store := &blockedRead{memoryStore: &memoryStore{}, gate: newGate()}
			if want.ok {
				if err := store.memoryStore.Set(ctx, "k", shored.L2Entry{Value: []byte("42"), ExpiresAt: time.Now().Add(time.Minute)}); err != nil {
					t.Fatal(err)
				}
			}
			c := shored.New[int](shored.WithL2(store))
			defer c.Close()
			var calls [16]<-chan getResult
			for i := range calls {
				calls[i] = asyncGet(ctx, c, "k")
			}
			synctest.Wait()
			if n := store.reads.Load(); n != 1 {
				t.Errorf("overlapping Get calls issued %d reads, want 1", n)
			}
			close(store.release)
			for _, call := range calls {
				if got := <-call; got != want {
					t.Errorf("caller got %+v, want %+v", got, want)
				}
			}
			if v, ok, err := c.Get(ctx, "k"); (getResult{v, ok, err}) != want {
				t.Errorf("next Get = %d, %t, %v", v, ok, err)
			}
			wantReads := int32(1)
			if !want.ok {
				wantReads++
			}
			if n := store.reads.Load(); n != wantReads {
				t.Errorf("after next Get %d reads, want %d", n, wantReads)
			}
		})
	}
}

func TestGetInitiatorCanLeave(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &blockedRead{memoryStore: &memoryStore{}, gate: newGate()}
		if err := store.memoryStore.Set(t.Context(), "k", shored.L2Entry{Value: []byte("7"), ExpiresAt: time.Now().Add(time.Minute)}); err != nil {
			t.Fatal(err)
		}
		errors := make(chan error, 2)
		c := shored.New[int](shored.WithL2(store), shored.WithSyncEvents(), shored.WithEvents(shored.Events{
			L2Error: func(_ context.Context, _ string, err error) { errors <- err },
		}))
		ctx, cancel := context.WithCancel(t.Context())
		first := asyncGet(ctx, c, "k")
		<-store.started
		second := asyncGet(t.Context(), c, "k")
		synctest.Wait()
		cancel()
		synctest.Wait()
		if len(first) != 1 || (<-first) != (getResult{}) {
			t.Error("canceled caller did not leave with a miss")
		}
		if len(second) != 0 {
			t.Error("canceling the initiator ended the other call")
		}
		close(store.release)
		if got := <-second; got != (getResult{value: 7, ok: true}) {
			t.Errorf("other caller got %+v", got)
		}
		c.Close()
		<-c.Done()
		if len(errors) != 0 || store.reads.Load() != 1 {
			t.Errorf("%d errors and %d reads", len(errors), store.reads.Load())
		}
	})
}

// Hold responses even after cancellation to expose stale registrations.
type heldLookup struct {
	memoryStore
	started chan context.Context
	release chan struct{}
}

func (s *heldLookup) Get(ctx context.Context, key string) (shored.L2Entry, bool, error) {
	e, ok, err := s.memoryStore.Get(ctx, key)
	s.started <- ctx
	<-s.release
	return e, ok, err
}

func TestLastGetCancelsLookup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &heldLookup{started: make(chan context.Context, 2), release: make(chan struct{})}
		ctx := t.Context()
		if err := store.Set(ctx, "k", shored.L2Entry{Value: []byte("7"), ExpiresAt: time.Now().Add(time.Minute)}); err != nil {
			t.Fatal(err)
		}
		c := shored.New[int](shored.WithL2(store))
		defer c.Close()
		a, cancelA := context.WithCancel(ctx)
		b, cancelB := context.WithCancel(ctx)
		first := asyncGet(a, c, "k")
		read := <-store.started
		second := asyncGet(b, c, "k")
		synctest.Wait()
		cancelB()
		<-second
		if read.Err() != nil {
			t.Error("one waiter remains but the read was canceled")
		}
		cancelA()
		<-first
		if read.Err() != context.Canceled {
			t.Error("last caller left but the read is still active")
		}
		if err := store.Delete(ctx, "k"); err != nil {
			t.Fatal(err)
		}
		next := asyncGet(ctx, c, "k")
		synctest.Wait()
		if n := store.reads.Load(); n != 2 {
			t.Errorf("next caller joined an abandoned read, got %d reads", n)
		}
		close(store.release)
		if got := <-next; got != (getResult{}) {
			t.Errorf("next caller got %+v, want miss", got)
		}
		synctest.Wait()
		if _, ok, err := c.Get(ctx, "k"); err != nil || ok {
			t.Errorf("abandoned reply refilled key: %t, %v", ok, err)
		}
	})
}

func TestCloseCancelsSharedGet(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &heldLookup{started: make(chan context.Context, 2), release: make(chan struct{})}
		ctx := t.Context()
		c := shored.New[int](shored.WithL2(store))
		first := asyncGet(ctx, c, "key")
		old := <-store.started
		if err := c.Delete(ctx, "key"); err != nil {
			t.Fatal(err)
		}
		second := asyncGet(ctx, c, "key")
		current := <-store.started
		c.Close()
		synctest.Wait()
		if old.Err() != context.Canceled || current.Err() != context.Canceled {
			t.Errorf("after Close, detached context = %v, current = %v", old.Err(), current.Err())
		}
		select {
		case <-c.Done():
			t.Error("Done did not wait for outstanding reads")
		default:
		}
		close(store.release)
		<-first
		<-second
		<-c.Done()
	})
}

// The first read fails inside cache-owned code after callers have joined.
type interruptedRead struct {
	*blockedRead
	interrupt func()
}

func (s *interruptedRead) Get(ctx context.Context, key string) (shored.L2Entry, bool, error) {
	e, ok, err := s.blockedRead.Get(ctx, key)
	if s.reads.Load() == 1 {
		s.interrupt()
	}
	return e, ok, err
}

func TestSharedReadPanic(t *testing.T) {
	checkInterruptedRead(t, func() { panic("store unavailable") }, "store unavailable")
}

func TestSharedReadGoexit(t *testing.T) {
	checkInterruptedRead(t, runtime.Goexit, "exited without returning")
}

func checkInterruptedRead(t *testing.T, interrupt func(), want string) {
	t.Helper()
	for _, mode := range []string{"demand", "peer"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := t.Context()
				store := &interruptedRead{&blockedRead{memoryStore: &memoryStore{}, gate: newGate()}, interrupt}
				bus := &notifiedStore{L2Store: store}
				reports := make(chan error, 4)
				c := shored.New[int](
					shored.WithL2(bus), shored.WithBackplaneRefreshLimit(1), shored.WithSyncEvents(),
					shored.WithEvents(shored.Events{
						L2Error: func(_ context.Context, _ string, err error) { reports <- err },
					}),
				)
				defer c.Close()
				if mode == "peer" {
					if err := c.Set(ctx, "k", 1); err != nil {
						t.Fatal(err)
					}
					bus.notify(t, "k", shored.L2Set)
				}
				a, b := asyncGet(ctx, c, "k"), asyncGet(ctx, c, "k")
				synctest.Wait()
				close(store.release)
				synctest.Wait()
				if len(a) != 1 || len(b) != 1 || <-a != (getResult{}) || <-b != (getResult{}) {
					t.Fatal("joined readers did not both return a miss")
				}
				if len(reports) != 1 || !strings.Contains((<-reports).Error(), want) {
					t.Fatalf("want one L2Error containing %q", want)
				}
				if err := store.Set(ctx, "k", shored.L2Entry{Value: []byte("9"), ExpiresAt: time.Now().Add(time.Minute)}); err != nil {
					t.Fatal(err)
				}
				if mode == "peer" {
					bus.notify(t, "k", shored.L2Set)
					synctest.Wait()
					if store.reads.Load() != 2 {
						t.Fatal("next notification could not reuse the slot")
					}
				}
				if v, ok, err := c.Get(ctx, "k"); err != nil || !ok || v != 9 || store.reads.Load() != 2 {
					t.Errorf("retry = %d, %t, %v, reads = %d", v, ok, err, store.reads.Load())
				}
			})
		})
	}
}

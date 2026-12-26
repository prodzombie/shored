package shored

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func splitWait[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
		var zero T
		return zero
	}
}

func splitGate(t *testing.T) (<-chan struct{}, func()) {
	ch := make(chan struct{})
	release := sync.OnceFunc(func() { close(ch) })
	t.Cleanup(release)
	return ch, release
}

func splitCall(f func() error) <-chan error {
	result := make(chan error, 1)
	go func() { result <- f() }()
	return result
}

func splitOK(t *testing.T, result <-chan error, what string) {
	t.Helper()
	if err := splitWait(t, result, what); err != nil {
		t.Fatalf("%s returned %v", what, err)
	}
}

func splitPending(t *testing.T, done <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-done:
		t.Fatalf("Done closed during %s", what)
	case <-time.After(20 * time.Millisecond):
	}
}

func TestSplitLateLoaderAndCoordinator(t *testing.T) {
	ctx := t.Context()
	caller, cancel := context.WithCancel(ctx)
	defer cancel()
	admitted, started, handler := make(chan struct{}), make(chan error, 1), make(chan struct{})
	register, resume := splitGate(t)
	loader, finish := splitGate(t)
	callback, release := splitGate(t)
	var events atomic.Int32
	record := func(context.Context, string) { events.Add(1) }
	c := New[int](WithSyncEvents(), WithEvents(Events{
		Hit: record, Miss: record, Set: record, Delete: record, Expire: record,
		BackgroundLoadError: func(context.Context, string, error) {
			close(handler)
			<-callback
		},
	}))
	if err := c.Set(ctx, "live", 42); err != nil {
		t.Fatal(err)
	}
	before, _ := c.table.get("live")
	done := c.Done()
	call := splitCall(func() error {
		_, err := c.GetOrLoad(caller, "late", func(ctx context.Context) (int, error) {
			started <- ctx.Err()
			<-loader
			return 0, ctx.Err()
		}, func(*callConfig) {
			close(admitted)
			<-register
		})
		return err
	})
	splitWait(t, admitted, "admission")
	closed := make(chan struct{}, 8)
	for range cap(closed) {
		go func() {
			c.Close()
			closed <- struct{}{}
		}()
	}
	for range cap(closed) {
		splitWait(t, closed, "concurrent Close")
	}
	splitPending(t, done, "admitted call")
	check := func() {
		t.Helper()
		count := events.Load()
		if v, ok, err := c.Get(ctx, "live"); v != 0 || ok || err != ErrClosed {
			t.Fatalf("closed Get = (%d, %t, %v)", v, ok, err)
		}
		v, err := c.GetOrLoad(ctx, "missing", func(context.Context) (int, error) {
			events.Add(1)
			return 9, nil
		})
		if v != 0 || err != ErrClosed {
			t.Fatalf("closed GetOrLoad = (%d, %v)", v, err)
		}
		if c.Set(ctx, "live", 1) != ErrClosed || c.Expire(ctx, "live") != ErrClosed || c.Delete(ctx, "live") != ErrClosed {
			t.Fatal("closed cache accepted a mutation")
		}
		if after, ok := c.table.get("live"); !ok || after != before || events.Load() != count {
			t.Fatal("rejected calls changed the entry or triggered callbacks")
		}
		if c.Done() != done {
			t.Fatal("Done changed channels")
		}
	}
	check()
	resume()
	if err := splitWait(t, started, "late loader"); err != context.Canceled {
		t.Fatalf("loader started with context error %v", err)
	}
	cancel()
	if err := splitWait(t, call, "caller leaving"); err != context.Canceled {
		t.Fatalf("caller returned %v", err)
	}
	splitPending(t, done, "detached loader")
	finish()
	splitWait(t, handler, "coordinator reporting failure")
	splitPending(t, done, "coordinator callback")
	release()
	splitWait(t, done, "shutdown")
	c.Close()
	check()
}

type splitStore struct {
	read  func(context.Context, string) (L2Entry, bool, error)
	write func(string, string) error
}

func (s *splitStore) Get(ctx context.Context, key string) (L2Entry, bool, error) {
	if s.read != nil {
		return s.read(ctx, key)
	}
	return L2Entry{}, false, nil
}

func (s *splitStore) Set(_ context.Context, key string, e L2Entry) error {
	return s.write(key, "set "+string(e.Value))
}

func (s *splitStore) Delete(_ context.Context, key string) error {
	return s.write(key, "delete")
}

type splitBus struct {
	*splitStore
	messages chan L2Notification
	ctx      context.Context
}

func (b *splitBus) Subscribe(ctx context.Context) (<-chan L2Notification, error) {
	b.ctx = ctx
	return b.messages, nil
}

func (b *splitBus) Expire(_ context.Context, key string) error {
	return b.write(key, "expire")
}

func (b *splitBus) notify(t *testing.T, action L2Action) {
	t.Helper()
	for _, msg := range []L2Notification{{Key: "a", Action: action}, {}} {
		select {
		case b.messages <- msg:
		case <-time.After(5 * time.Second):
			t.Fatalf("peer %s blocked", action)
		}
	}
}

func splitSubscribe(t *testing.T, s *splitStore, opts ...Option) (*Cache[int], *splitBus, func()) {
	b := &splitBus{splitStore: s, messages: make(chan L2Notification)}
	c := New[int](append(opts, WithL2(b))...)
	stop := sync.OnceFunc(func() { close(b.messages) })
	t.Cleanup(stop)
	t.Cleanup(c.Close)
	return c, b, stop
}

func TestSplitOverlappingLoaders(t *testing.T) {
	var writes atomic.Int32
	s := &splitStore{write: func(string, string) error {
		writes.Add(1)
		return nil
	}}
	c, bus, stop := splitSubscribe(t, s, WithDefaultLoadLifetime(0))
	done := c.Done()
	start := func(closeCache bool) (context.Context, func(), <-chan error) {
		t.Helper()
		started := make(chan context.Context, 1)
		wait, resume := splitGate(t)
		result := splitCall(func() error {
			v, err := c.GetOrLoad(t.Context(), "a", func(ctx context.Context) (int, error) {
				started <- ctx
				<-wait
				if closeCache {
					c.Close()
				}
				return 7, nil
			})
			if v != 7 || err != nil {
				return fmt.Errorf("GetOrLoad = (%d, %v)", v, err)
			}
			return nil
		})
		return splitWait(t, started, "loader start"), resume, result
	}
	old, finishOld, first := start(false)
	bus.notify(t, L2Delete)
	middle, finishMiddle, second := start(true)
	bus.notify(t, L2Expire)
	current, finishCurrent, third := start(false)
	if old.Err() != nil || middle.Err() != nil || current.Err() != nil {
		t.Fatal("invalidation canceled an active loader")
	}
	finishMiddle()
	splitOK(t, second, "loader calling Close")
	splitWait(t, old.Done(), "old loader cancellation")
	splitWait(t, current.Done(), "current loader cancellation")
	splitWait(t, bus.ctx.Done(), "subscription cancellation")
	finishOld()
	splitOK(t, first, "superseded loader")
	if writes.Load() != 0 {
		t.Fatal("an obsolete loader published to L2")
	}
	finishCurrent()
	splitOK(t, third, "current loader")
	splitPending(t, done, "subscription cleanup")
	stop()
	splitWait(t, done, "subscription shutdown")
}

func TestSplitReadShutdown(t *testing.T) {
	for _, mode := range []string{"shared Get", "peer refresh"} {
		t.Run(mode, func(t *testing.T) {
			started := make(chan context.Context, 1)
			wait, finish := splitGate(t)
			s := &splitStore{
				read: func(ctx context.Context, key string) (L2Entry, bool, error) {
					started <- ctx
					<-wait
					return L2Entry{}, false, ctx.Err()
				},
				write: func(string, string) error { return nil },
			}
			var c *Cache[int]
			var call <-chan error
			var stop func()
			if mode == "shared Get" {
				c = New[int](WithL2(s))
				call = splitCall(func() error {
					v, ok, err := c.Get(t.Context(), "a")
					if ok || v != 0 {
						return fmt.Errorf("shutdown Get = (%d, %t)", v, ok)
					}
					return err
				})
			} else {
				var bus *splitBus
				c, bus, stop = splitSubscribe(t, s)
				if err := c.Set(t.Context(), "a", 1); err != nil {
					t.Fatal(err)
				}
				bus.notify(t, L2Set)
			}
			read := splitWait(t, started, mode)
			done := c.Done()
			splitOK(t, splitCall(func() error {
				c.Close()
				return nil
			}), "Close")
			splitWait(t, read.Done(), "read cancellation")
			if call != nil {
				splitOK(t, call, "Get returning before store cleanup")
			} else {
				stop()
			}
			splitPending(t, done, mode)
			finish()
			splitWait(t, done, "read shutdown")
		})
	}
}

func TestSplitPublicationOrder(t *testing.T) {
	ctx := t.Context()
	set, releaseSet := splitGate(t)
	expire, releaseExpire := splitGate(t)
	del, releaseDelete := splitGate(t)
	failure := errors.New("store unavailable")
	var reads atomic.Int32
	calls := make(chan string, 8)
	var busy atomic.Bool
	s := &splitStore{
		read: func(context.Context, string) (L2Entry, bool, error) {
			reads.Add(1)
			return L2Entry{Value: []byte("9"), ExpiresAt: time.Now().Add(time.Hour)}, true, nil
		},
		write: func(key, op string) error {
			if key == "a" {
				if busy.Swap(true) {
					calls <- "overlapping " + op
					return nil
				}
				defer busy.Store(false)
			}
			calls <- key + " " + op
			if key == "a" {
				switch op {
				case "set 1":
					<-set
					return failure
				case "expire":
					<-expire
				case "delete":
					<-del
				}
			}
			return nil
		},
	}
	report := make(chan error, 2)
	c, bus, _ := splitSubscribe(t, s, WithSyncEvents(), WithEvents(Events{
		L2Error: func(_ context.Context, _ string, err error) { report <- err },
	}))
	expect := func(want string) {
		t.Helper()
		if got := splitWait(t, calls, want); got != want {
			t.Fatalf("next publication = %q, want %q", got, want)
		}
	}
	local := func(want int, fresh bool) {
		t.Helper()
		splitOK(t, splitCall(func() error {
			for {
				e, ok := c.table.get("a")
				if !ok && want == 0 || ok && e.value == want && e.isFresh(time.Now()) == fresh {
					return nil
				}
				if ctx.Err() != nil {
					return ctx.Err()
				}
				runtime.Gosched()
			}
		}), fmt.Sprintf("local value %d, fresh %t", want, fresh))
	}
	miss := func() {
		t.Helper()
		if v, ok, err := c.Get(ctx, "a"); v != 0 || ok || err != nil || reads.Load() != 0 {
			t.Fatalf("pending Get = (%d, %t, %v), L2 reads = %d", v, ok, err, reads.Load())
		}
	}
	first := splitCall(func() error { return c.Set(ctx, "a", 1) })
	expect("a set 1")
	second := splitCall(func() error { return c.Expire(ctx, "a") })
	local(1, false)
	third := splitCall(func() error { return c.Delete(ctx, "a") })
	local(0, false)
	splitOK(t, splitCall(func() error { return c.Set(ctx, "b", 2) }), "independent Set")
	expect("b set 2")
	miss()
	releaseSet()
	splitOK(t, first, "failed Set")
	if err := splitWait(t, report, "L2Error"); !errors.Is(err, failure) {
		t.Fatalf("L2Error = %v", err)
	}
	expect("a expire")
	miss()
	fourth := splitCall(func() error { return c.Set(ctx, "a", 4) })
	local(4, true)
	bus.notify(t, L2Delete)
	local(0, false)
	miss()
	releaseExpire()
	splitOK(t, second, "Expire")
	expect("a delete")
	miss()
	releaseDelete()
	splitOK(t, third, "Delete")
	expect("a set 4")
	splitOK(t, fourth, "Set after first failed")
	if v, ok, err := c.Get(ctx, "a"); v != 9 || !ok || err != nil || reads.Load() != 1 {
		t.Fatalf("Get after drain = (%d, %t, %v), L2 reads = %d", v, ok, err, reads.Load())
	}
}

type splitVersioned struct{ *splitStore }

func (s splitVersioned) GetForLoad(context.Context, string) (L2Entry, string, bool, error) {
	return L2Entry{}, "v1", false, nil
}

func (s splitVersioned) SetIfVersion(_ context.Context, key string, e L2Entry, version string) (bool, error) {
	return false, s.write(key, version+" "+string(e.Value))
}

func TestSplitRejectedPublication(t *testing.T) {
	ctx := t.Context()
	calls := make(chan string, 4)
	wait, release := splitGate(t)
	store := splitVersioned{&splitStore{
		write: func(key, op string) error {
			calls <- key + " " + op
			<-wait
			return nil
		},
		read: func(context.Context, string) (L2Entry, bool, error) {
			return L2Entry{Value: []byte("8"), ExpiresAt: time.Now().Add(time.Hour)}, true, nil
		},
	}}
	var sets atomic.Int32
	c := New[int](WithL2(store), WithEvents(Events{Set: func(context.Context, string) { sets.Add(1) }}))
	result := splitCall(func() error {
		v, err := c.GetOrLoad(ctx, "a", func(context.Context) (int, error) { return 7, nil })
		if v != 7 || err != nil {
			return fmt.Errorf("GetOrLoad = (%d, %v)", v, err)
		}
		return nil
	})
	if op := splitWait(t, calls, "conditional write"); op != "a v1 7" {
		t.Fatalf("conditional write = %q", op)
	}
	if _, ok, err := c.Get(ctx, "a"); ok || err != nil {
		t.Fatalf("Get during conditional write = (%t, %v)", ok, err)
	}
	release()
	splitOK(t, result, "rejected write")
	if v, ok, err := c.Get(ctx, "a"); v != 8 || !ok || err != nil {
		t.Fatalf("Get after rejection = (%d, %t, %v)", v, ok, err)
	}
	c.Close()
	splitWait(t, c.Done(), "shutdown")
	if sets.Load() != 0 {
		t.Fatal("rejected publication emitted Set")
	}
}

func TestSplitEncodingFailureAndAsyncHandler(t *testing.T) {
	ctx := t.Context()
	var reads, writes atomic.Int32
	s := &splitStore{
		read: func(context.Context, string) (L2Entry, bool, error) {
			reads.Add(1)
			return L2Entry{}, false, nil
		},
		write: func(string, string) error {
			writes.Add(1)
			return nil
		},
	}
	report := make(chan error, 1)
	shutdown, begin := splitGate(t)
	cleanup, finish := splitGate(t)
	var c *Cache[float64]
	c = New[float64](WithL2(s), WithEvents(Events{
		L2Error: func(_ context.Context, _ string, err error) {
			<-shutdown
			c.Close()
			report <- err
			<-cleanup
		},
	}))
	done := c.Done()
	splitOK(t, splitCall(func() error { return c.Set(ctx, "a", math.NaN(), WithTTL(-time.Hour)) }), "invalid JSON")
	if _, ok, err := c.Get(ctx, "a"); ok || err != nil || reads.Load() != 1 || writes.Load() != 0 {
		t.Fatalf("after encoding failure: hit %t, error %v, reads %d, writes %d", ok, err, reads.Load(), writes.Load())
	}
	begin()
	var unsupported *json.UnsupportedValueError
	if err := splitWait(t, report, "Close from async handler"); !errors.As(err, &unsupported) {
		t.Fatalf("encoding error = %v", err)
	}
	splitPending(t, done, "async handler")
	finish()
	splitWait(t, done, "async handler shutdown")
}

func TestSplitStateOwners(t *testing.T) {
	c := New[int](WithL2(&splitStore{write: func(string, string) error { return nil }}))
	if err := c.Set(t.Context(), "a", 1); err != nil {
		t.Fatal(err)
	}
	c.Close()
	splitWait(t, c.Done(), "shutdown")
	root := reflect.TypeFor[Cache[int]]().PkgPath()
	life, queue := root+"/internal/lifecycle", root+"/internal/writequeue"
	found := make(map[string]bool)
	var visit func(reflect.Value, string)
	visit = func(v reflect.Value, owner string) {
		v = reflect.Indirect(v)
		if !v.IsValid() {
			return
		}
		switch path := v.Type().PkgPath(); path {
		case life, queue:
			owner = path
			found[path] = true
		case root, "":
		default:
			return
		}
		if owner == queue && v.Kind() == reflect.Map && v.Type().Key().Kind() == reflect.String && v.Len() != 0 {
			t.Errorf("idle queue retains %d keys", v.Len())
		}
		if v.Kind() == reflect.Struct {
			for i := range v.NumField() {
				visit(v.Field(i), owner)
			}
		}
	}
	visit(reflect.ValueOf(c), root)
	for _, path := range []string{life, queue} {
		if !found[path] {
			t.Errorf("cache has no state owned by %s", path)
		}
	}
}

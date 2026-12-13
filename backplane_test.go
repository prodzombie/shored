package shored_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prodzombie/shored"
	"github.com/prodzombie/shored/fakeclock"
)

type notifiedStore struct {
	shored.L2Store
	messages chan shored.L2Notification
	deletes  atomic.Int32
	expires  atomic.Int32
}

func (s *notifiedStore) Subscribe(ctx context.Context) (<-chan shored.L2Notification, error) {
	s.messages = make(chan shored.L2Notification)
	context.AfterFunc(ctx, func() { close(s.messages) })
	return s.messages, nil
}

func (s *notifiedStore) Delete(ctx context.Context, key string) error {
	s.deletes.Add(1)
	return s.L2Store.Delete(ctx, key)
}

// The second unbuffered send waits until the first has been handled.
func (s *notifiedStore) notify(t *testing.T, key string, action shored.L2Action) {
	t.Helper()
	for _, msg := range []shored.L2Notification{{Key: key, Action: action}, {}} {
		select {
		case s.messages <- msg:
		case <-time.After(time.Second):
			t.Fatal("subscription blocked")
		}
	}
}

func TestBackplaneInvalidation(t *testing.T) {
	for _, action := range []shored.L2Action{shored.L2Delete, shored.L2Expire} {
		ctx := t.Context()
		store := &memoryStore{}
		bus := &notifiedStore{L2Store: store}
		c := shored.New[int](shored.WithL2(bus), shored.WithCapacity(1))
		stale := shored.WithStaleIfError(time.Minute, time.Second)
		if err := c.Set(ctx, "k", 42, stale); err != nil {
			t.Fatal(err)
		}
		if err := store.Delete(ctx, "k"); err != nil {
			t.Fatal(err)
		}
		bus.notify(t, "k", action)
		if store.reads.Load() != 0 || bus.deletes.Load() != 0 {
			t.Fatal("invalidation contacted the store")
		}
		if _, ok, err := c.Get(ctx, "k"); err != nil || ok {
			t.Fatalf("%v left a hit: %v, %v", action, ok, err)
		}
		got, err := c.GetOrLoad(ctx, "k", failingLoader, stale)
		if action == shored.L2Expire && (got != 42 || err != nil) {
			t.Errorf("Expire fallback = %d, %v", got, err)
		}
		if action == shored.L2Delete && err != errDatabaseDown {
			t.Errorf("Delete fallback = %d, %v", got, err)
		}
		c.Close()
		receive(t, c.Done(), "subscription shutdown")
		select {
		case _, ok := <-bus.messages:
			if ok {
				t.Fatal("subscription still sending")
			}
		default:
			t.Fatal("subscription still open after Done")
		}
	}
}

func TestBackplaneSelectiveRefresh(t *testing.T) {
	ctx := t.Context()
	store := &blockedRead{memoryStore: &memoryStore{}, gate: newGate()}
	bus := &notifiedStore{L2Store: store}
	missed := make(chan struct{}, 2)
	c := shored.New[int](shored.WithL2(bus), shored.WithSyncEvents(), shored.WithEvents(shored.Events{
		Miss: func(context.Context, string) { missed <- struct{}{} },
	}))
	defer c.Close()
	if err := c.Set(ctx, "warm", 1); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"cold", "warm"} {
		if err := store.memoryStore.Set(ctx, key, shored.L2Entry{Value: []byte("2"), ExpiresAt: time.Now().Add(time.Minute)}); err != nil {
			t.Fatal(err)
		}
		bus.notify(t, key, shored.L2Set)
	}
	receive(t, store.started, "background read")
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, ok, err := c.Get(canceled, "warm"); ok || err != nil {
		t.Fatalf("old value remained fresh: %t, %v", ok, err)
	}
	receive(t, missed, "Get miss")
	call := getOrLoadAsync(ctx, c, "warm", failingLoader)
	receive(t, missed, "GetOrLoad waiting for synchronization")
	close(store.release)
	if got := receive(t, call, "synchronized value"); got.err != nil || got.value != 2 {
		t.Fatalf("GetOrLoad = %+v", got)
	}
	if got, ok, err := c.Get(ctx, "warm"); err != nil || !ok || got != 2 {
		t.Fatalf("local Get = %d, %t, %v", got, ok, err)
	}
	c.Close()
	receive(t, c.Done(), "refresh shutdown")
	if n := store.reads.Load(); n != 1 {
		t.Errorf("%d remote reads, want one for warm only", n)
	}
	if n := store.writes.Load(); n != 1 {
		t.Errorf("%d remote writes, want original Set only", n)
	}
}

func TestBackplaneDetachesObsoleteLoad(t *testing.T) {
	for _, action := range []shored.L2Action{shored.L2Set, shored.L2Expire, shored.L2Delete} {
		ctx := t.Context()
		store := &memoryStore{}
		bus := &notifiedStore{L2Store: store}
		joined := make(chan struct{})
		c := shored.New[int](shored.WithL2(bus), shored.WithOnJoin(func() { close(joined) }))
		g := newGate()
		first := getOrLoadAsync(ctx, c, "k", g.loader(1, nil))
		receive(t, g.started, "old loader")
		want := 3
		if action == shored.L2Set {
			if err := store.Set(ctx, "k", shored.L2Entry{Value: []byte("2"), ExpiresAt: time.Now().Add(time.Minute)}); err != nil {
				t.Fatal(err)
			}
			want = 2
		}
		bus.notify(t, "k", action)
		later := getOrLoadAsync(ctx, c, "k", func(context.Context) (int, error) { return 3, nil })
		select {
		case got := <-later:
			if got.err != nil || got.value != want {
				t.Errorf("%v later demand = %+v, want %d", action, got, want)
			}
		case <-joined:
			t.Errorf("%v joined a superseded loader", action)
		case <-time.After(time.Second):
			t.Error("later demand blocked")
		}
		close(g.release)
		if got := receive(t, first, "old caller"); got.value != 1 || got.err != nil {
			t.Errorf("old result = %+v", got)
		}
		if got, ok, err := c.Get(ctx, "k"); err != nil || !ok || got != want {
			t.Errorf("%v Get = %d, %t, %v; want %d", action, got, ok, err, want)
		}
		c.Close()
		receive(t, c.Done(), "shutdown")
	}
}

func (s *notifiedStore) Expire(ctx context.Context, key string) error {
	s.expires.Add(1)
	return s.L2Store.Delete(ctx, key)
}

func TestBackplaneForwardsExpiration(t *testing.T) {
	bus := &notifiedStore{L2Store: &memoryStore{}}
	c := shored.New[int](shored.WithL2(bus))
	defer c.Close()
	if err := c.Expire(t.Context(), "cold"); err != nil {
		t.Fatal(err)
	}
	if err := c.Delete(t.Context(), "cold"); err != nil {
		t.Fatal(err)
	}
	if bus.expires.Load() != 1 || bus.deletes.Load() != 1 {
		t.Fatalf("Expire = %d, Delete = %d, want one each", bus.expires.Load(), bus.deletes.Load())
	}
}

type failedSync struct {
	*notifiedStore
	*gate
	attempts atomic.Int32
}

func (s *failedSync) GetForLoad(ctx context.Context, key string) (shored.L2Entry, string, bool, error) {
	s.once.Do(func() { close(s.started) })
	select {
	case <-s.release:
		return shored.L2Entry{}, "partial", false, errDatabaseDown
	case <-ctx.Done():
		return shored.L2Entry{}, "", false, ctx.Err()
	}
}
func (s *failedSync) SetIfVersion(context.Context, string, shored.L2Entry, string) (bool, error) {
	s.attempts.Add(1)
	return false, nil
}

func TestBackplaneFailedVersionRead(t *testing.T) {
	ctx := t.Context()
	raw := &memoryStore{}
	bus := &failedSync{notifiedStore: &notifiedStore{L2Store: raw}, gate: newGate()}
	missed := make(chan struct{}, 2)
	reports := make(chan error, 3)
	c := shored.New[int](shored.WithL2(bus), shored.WithSyncEvents(), shored.WithEvents(shored.Events{
		Miss:    func(context.Context, string) { missed <- struct{}{} },
		L2Error: func(_ context.Context, _ string, err error) { reports <- err },
	}))
	defer c.Close()
	if err := c.Set(ctx, "k", 1); err != nil {
		t.Fatal(err)
	}
	bus.notify(t, "k", shored.L2Set)
	receive(t, bus.started, "synchronization")
	call := getOrLoadAsync(ctx, c, "k", func(context.Context) (int, error) { return 2, nil })
	receive(t, missed, "waiting caller")
	close(bus.release)
	if got := receive(t, call, "local loader"); got.err != nil || got.value != 2 {
		t.Errorf("caller got %+v", got)
	}
	if got, ok, err := c.Get(ctx, "k"); err != nil || !ok || got != 2 {
		t.Errorf("local Get = %d, %t, %v", got, ok, err)
	}
	c.Close()
	receive(t, c.Done(), "shutdown")
	if n := bus.attempts.Load(); n != 0 {
		t.Errorf("%d writes with a failed version read", n)
	}
	if e, ok, err := raw.Get(ctx, "k"); err != nil || !ok || string(e.Value) != "1" {
		t.Errorf("L2 changed to %s (%t, %v)", e.Value, ok, err)
	}
	if len(reports) != 1 || !errors.Is(<-reports, errDatabaseDown) {
		t.Fatal("expected one report of the read failure")
	}
}

type reconnectStore struct {
	*notifiedStore
	attempts  int
	connected chan struct{}
}

func (s *reconnectStore) Subscribe(context.Context) (<-chan shored.L2Notification, error) {
	s.attempts++
	if s.attempts == 1 {
		return nil, errDatabaseDown
	}
	s.messages = make(chan shored.L2Notification)
	s.connected <- struct{}{}
	return s.messages, nil
}

func TestBackplaneReconnect(t *testing.T) {
	clock := fakeclock.New(time.Unix(1, 0))
	store := &memoryStore{}
	bus := &reconnectStore{notifiedStore: &notifiedStore{L2Store: store}, connected: make(chan struct{}, 1)}
	reports := make(chan error, 4)
	c := shored.New[int](shored.WithL2(bus), shored.WithClock(clock), shored.WithSyncEvents(),
		shored.WithEvents(shored.Events{L2Error: func(_ context.Context, _ string, err error) { reports <- err }}))
	defer c.Close()
	if err := receive(t, reports, "startup error"); !errors.Is(err, errDatabaseDown) {
		t.Fatal(err)
	}
	for range 2 {
		waitForTimers(t, clock, 1)
		if err := c.Set(t.Context(), "k", 1); err != nil {
			t.Fatal(err)
		}
		if v, ok, err := c.Get(t.Context(), "k"); err != nil || !ok || v != 1 {
			t.Fatal("local cache unavailable")
		}
		clock.Advance(time.Second)
		receive(t, bus.connected, "reconnect")
		if err := store.Delete(t.Context(), "k"); err != nil {
			t.Fatal(err)
		}
		bus.notify(t, "k", shored.L2Delete)
		if _, ok, err := c.Get(t.Context(), "k"); err != nil || ok {
			t.Fatal("missed invalidation after reconnect")
		}
		close(bus.messages)
		receive(t, reports, "dropped subscription")
	}
	waitForTimers(t, clock, 1)
	c.Close()
	receive(t, c.Done(), "interrupted reconnect")
	if clock.Pending() != 0 || bus.attempts != 3 {
		t.Errorf("timers = %d, attempts = %d", clock.Pending(), bus.attempts)
	}
}

func TestBackplaneCoalescesSetBurst(t *testing.T) {
	ctx := t.Context()
	store := &blockedRead{memoryStore: &memoryStore{}, gate: newGate()}
	bus := &notifiedStore{L2Store: store}
	missed := make(chan struct{}, 1)
	c := shored.New[int](shored.WithL2(bus), shored.WithSyncEvents(), shored.WithEvents(shored.Events{
		Miss: func(context.Context, string) { missed <- struct{}{} },
	}))
	defer c.Close()
	if err := c.Set(ctx, "k", 1); err != nil {
		t.Fatal(err)
	}
	update := func(v string) {
		if err := store.memoryStore.Set(ctx, "k", shored.L2Entry{Value: []byte(v), ExpiresAt: time.Now().Add(time.Minute)}); err != nil {
			t.Fatal(err)
		}
		bus.notify(t, "k", shored.L2Set)
	}
	update("2")
	receive(t, store.started, "initial read")
	call := getOrLoadAsync(ctx, c, "k", failingLoader)
	receive(t, missed, "joined read")
	for _, v := range []string{"3", "4", "5", "6"} {
		update(v)
	}
	close(store.release)
	if got := receive(t, call, "latest value"); got.err != nil || got.value != 6 {
		t.Errorf("caller got %+v, want 6", got)
	}
	if got, ok, err := c.Get(ctx, "k"); err != nil || !ok || got != 6 {
		t.Errorf("Get = %d, %t, %v", got, ok, err)
	}
	c.Close()
	receive(t, c.Done(), "drain")
	if n := store.reads.Load(); n != 2 {
		t.Errorf("got %d fetches, want one initial and one follow-up", n)
	}
}

func TestBackplaneRefreshLifetime(t *testing.T) {
	for _, scenario := range []string{"fail at stale deadline", "shutdown"} {
		t.Run(scenario, func(t *testing.T) {
			ctx := t.Context()
			clock := fakeclock.New(time.Unix(1, 0))
			bus := &failedSync{notifiedStore: &notifiedStore{L2Store: &memoryStore{}}, gate: newGate()}
			missed := make(chan struct{}, 2)
			c := shored.New[int](shored.WithL2(bus), shored.WithClock(clock), shored.WithSyncEvents(),
				shored.WithEvents(shored.Events{Miss: func(context.Context, string) { missed <- struct{}{} }}))
			defer c.Close()
			stale := shored.WithStaleIfError(time.Minute, time.Minute)
			if err := c.Set(ctx, "k", 1, stale); err != nil {
				t.Fatal(err)
			}
			clock.Advance(10 * time.Second)
			bus.notify(t, "k", shored.L2Set)
			receive(t, bus.started, "read")
			if scenario == "shutdown" {
				c.Close()
				receive(t, c.Done(), "cancellation of blocked refresh and subscription")
				return
			}
			clock.Advance(50 * time.Second)
			call := getOrLoadAsync(ctx, c, "k", failingLoader, stale)
			receive(t, missed, "joined stale refresh")
			close(bus.release)
			if got := receive(t, call, "fallback"); got.value != 1 || got.err != nil {
				t.Fatalf("at stale deadline = %+v", got)
			}
			clock.Advance(time.Nanosecond)
			if _, err := c.GetOrLoad(ctx, "k", failingLoader, stale); err != errDatabaseDown {
				t.Errorf("after stale deadline = %v", err)
			}
			c.Close()
			receive(t, c.Done(), "shutdown")
		})
	}
}

func TestBackplaneShutdownIsNotStoreFailure(t *testing.T) {
	checkRefreshShutdown(t, false)
}

func TestBackplaneShutdownSkipsRetry(t *testing.T) {
	checkRefreshShutdown(t, true)
}

func checkRefreshShutdown(t *testing.T, retry bool) {
	t.Helper()
	store := &blockedRead{memoryStore: &memoryStore{}, gate: newGate()}
	bus := &notifiedStore{L2Store: store}
	reports := make(chan error, 1)
	c := shored.New[int](shored.WithL2(bus), shored.WithBackplaneRefreshLimit(1),
		shored.WithEvents(shored.Events{
			L2Error: func(_ context.Context, _ string, err error) { reports <- err },
		}))
	defer c.Close()
	if err := c.Set(t.Context(), "k", 1); err != nil {
		t.Fatal(err)
	}
	bus.notify(t, "k", shored.L2Set)
	receive(t, store.started, "background refresh")
	if retry {
		bus.notify(t, "k", shored.L2Set)
	}
	c.Close()
	receive(t, c.Done(), "cancellation of the refresh")
	if n := store.reads.Load(); n != 1 {
		t.Errorf("shutdown started a follow-up read, got %d reads", n)
	}
	select {
	case err := <-reports:
		t.Errorf("shutdown reported an L2 failure: %v", err)
	default:
	}
}

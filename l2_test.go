package shored_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prodzombie/shored"
	"github.com/prodzombie/shored/fakeclock"
)

// The store deliberately returns expired entries. Readers must enforce TTL.
type memoryStore struct {
	mu      sync.Mutex
	entries map[string]shored.L2Entry
	reads   atomic.Int32
}

func (s *memoryStore) Get(_ context.Context, key string) (shored.L2Entry, bool, error) {
	s.reads.Add(1)
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.entries[key]
	return e, ok, nil
}

func (s *memoryStore) Set(ctx context.Context, key string, e shored.L2Entry) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.entries == nil {
		s.entries = make(map[string]shored.L2Entry)
	}
	s.entries[key] = e
	return nil
}

func (s *memoryStore) Delete(_ context.Context, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.entries, key)
	return nil
}

func TestL2PublishesOnlyCurrentLoads(t *testing.T) {
	ctx := context.Background()
	store := &memoryStore{}
	writer := shored.New[int](shored.WithL2(store))
	for _, key := range []string{"loaded", "superseded"} {
		g := newGate()
		result := getOrLoadAsync(ctx, writer, key, g.loader(42, nil))
		receive(t, g.started, "loader")
		want := 42
		if key == "superseded" {
			want = 7
			if err := writer.Set(ctx, key, want); err != nil {
				t.Fatal(err)
			}
		}
		close(g.release)
		if got := receive(t, result, "loader result"); got.err != nil || got.value != 42 {
			t.Errorf("%s caller got %+v, want 42", key, got)
		}
		peer := shored.New[int](shored.WithL2(store))
		if v, ok, err := peer.Get(ctx, key); err != nil || !ok || v != want {
			t.Errorf("peer Get(%q) = (%d, %t, %v), want %d", key, v, ok, err, want)
		}
	}
}

type blockedRead struct {
	*memoryStore
	*gate
	writes atomic.Int32
}

func (s *blockedRead) Get(ctx context.Context, key string) (shored.L2Entry, bool, error) {
	e, ok, err := s.memoryStore.Get(ctx, key)
	s.once.Do(func() { close(s.started) })
	select {
	case <-s.release:
		return e, ok, err
	case <-ctx.Done():
		return shored.L2Entry{}, false, ctx.Err()
	}
}

func (s *blockedRead) Set(ctx context.Context, key string, e shored.L2Entry) error {
	s.writes.Add(1)
	return s.memoryStore.Set(ctx, key, e)
}

func TestGetOrLoadSharesL2Read(t *testing.T) {
	ctx := context.Background()
	clock := fakeclock.New(time.Unix(0, 0))
	store := &blockedRead{memoryStore: &memoryStore{}, gate: newGate()}
	writer := shored.New[int](shored.WithL2(store.memoryStore), shored.WithClock(clock))
	if err := writer.Set(ctx, "k", 42, shored.WithTTL(time.Second)); err != nil {
		t.Fatal(err)
	}
	joined := make(chan struct{})
	reader, log, finished := newLoggedCache(shored.WithClock(clock), shored.WithL2(store),
		shored.WithOnJoin(func() { close(joined) }))
	defer reader.Close()
	first := getOrLoadAsync(ctx, reader, "k", failingLoader)
	select {
	case <-store.started:
	case got := <-first:
		t.Fatalf("GetOrLoad returned %+v without consulting L2", got)
	case <-time.After(time.Second):
		t.Fatal("no remote lookup")
	}
	second := getOrLoadAsync(ctx, reader, "k", failingLoader)
	receive(t, joined, "the second caller to join")
	close(store.release)
	for _, call := range []<-chan result{first, second} {
		if got := receive(t, call, "remote result"); got.err != nil || got.value != 42 {
			t.Fatalf("GetOrLoad = %+v, want 42", got)
		}
	}
	receive(t, finished, "completion events")
	if got := log.only("LoadSuccess", "LoadError", "Set"); len(got) != 0 {
		t.Fatalf("events without a loader = %v", got)
	}
	if v, ok, err := reader.Get(ctx, "k"); err != nil || !ok || v != 42 || store.reads.Load() != 1 || store.writes.Load() != 0 {
		t.Fatalf("Get = (%d, %t, %v), reads %d, writes %d", v, ok, err, store.reads.Load(), store.writes.Load())
	}
	clock.Advance(time.Second + time.Nanosecond)
	if _, ok, err := reader.Get(ctx, "k"); err != nil || ok {
		t.Fatalf("after original deadline: hit %t, err %v", ok, err)
	}
}

func TestL2Invalidation(t *testing.T) {
	ctx := context.Background()
	stale := shored.WithStaleIfError(time.Minute, time.Second)
	for _, tc := range []struct {
		name          string
		expire, local bool
	}{
		{"delete", false, true},
		{"expire", true, true},
		{"delete cold", false, false},
		{"expire cold", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &memoryStore{}
			newCache := func() *shored.Cache[int] { return shored.New[int](shored.WithL2(store)) }
			c := newCache()
			if err := c.Set(ctx, "k", 42, stale); err != nil {
				t.Fatal(err)
			}
			if !tc.local {
				c = newCache()
			}
			invalidate := c.Delete
			if tc.expire {
				invalidate = c.Expire
			}
			if err := invalidate(ctx, "k"); err != nil {
				t.Fatal(err)
			}
			if _, ok, err := newCache().Get(ctx, "k"); err != nil || ok {
				t.Fatalf("cold peer = (hit %t, %v), want miss", ok, err)
			}
			v, err := c.GetOrLoad(ctx, "k", failingLoader, stale)
			if tc.expire && tc.local {
				if err != nil || v != 42 {
					t.Fatalf("local fallback = (%d, %v), want 42", v, err)
				}
			} else if err != errDatabaseDown {
				t.Fatalf("load error = %v, want %v", err, errDatabaseDown)
			}
		})
	}
}

type brokenStore struct{ err error }

func (s brokenStore) Get(_ context.Context, key string) (shored.L2Entry, bool, error) {
	if key == "decode" {
		return shored.L2Entry{Value: []byte("{"), ExpiresAt: time.Now().Add(time.Hour)}, true, nil
	}
	return shored.L2Entry{}, false, s.err
}

func (s brokenStore) Set(context.Context, string, shored.L2Entry) error { return s.err }
func (s brokenStore) Delete(context.Context, string) error              { return s.err }

func TestL2ErrorsAreBestEffort(t *testing.T) {
	ctx := context.Background()
	offline := errors.New("offline")
	var mu sync.Mutex
	got := make(map[string][]error)
	events := shored.Events{L2Error: func(_ context.Context, key string, err error) {
		mu.Lock()
		defer mu.Unlock()
		got[key] = append(got[key], err)
	}}
	c := shored.New[any](shored.WithL2(brokenStore{offline}), shored.WithSyncEvents(), shored.WithEvents(events))
	for _, key := range []string{"read", "decode"} {
		if _, ok, err := c.Get(ctx, key); err != nil || ok {
			t.Errorf("Get(%q) = (hit %t, %v), want miss", key, ok, err)
		}
	}
	loader := func(context.Context) (any, error) { return 42, nil }
	if v, err := c.GetOrLoad(ctx, "load", loader); err != nil || v != 42 {
		t.Errorf("load = (%v, %v), want 42", v, err)
	}
	for key, value := range map[string]any{"set": 7, "encode": make(chan int)} {
		if err := c.Set(ctx, key, value); err != nil {
			t.Error(err)
		}
		if v, ok, err := c.Get(ctx, key); err != nil || !ok || v != value {
			t.Errorf("local Get(%q) = (%v, %t, %v), want %v", key, v, ok, err, value)
		}
	}
	if err := c.Delete(ctx, "set"); err != nil {
		t.Error(err)
	}
	if err := c.Expire(ctx, "load"); err != nil {
		t.Error(err)
	}
	c.Close()
	<-c.Done()
	for key, ops := range map[string][]string{
		"read": {"get"}, "decode": {"get"}, "encode": {"set"},
		"set": {"set", "delete"}, "load": {"get", "set", "delete"},
	} {
		if len(got[key]) != len(ops) {
			t.Errorf("%s errors = %v, want %v", key, got[key], ops)
		}
		for _, op := range ops {
			found := false
			for _, err := range got[key] {
				if strings.Contains(err.Error(), op) && (key == "encode" || key == "decode" || errors.Is(err, offline)) {
					found = true
				}
			}
			if !found {
				t.Errorf("missing %s error for %s in %v", op, key, got[key])
			}
		}
	}
}

func TestFailedL2WriteReleasesTheNextWriter(t *testing.T) {
	for _, failure := range []string{"encoding", "store"} {
		t.Run(failure, func(t *testing.T) {
			store := &memoryStore{}
			ctx := t.Context()
			failed := make(chan error, 1)
			c := shored.New[any](shored.WithL2(store), shored.WithSyncEvents(), shored.WithEvents(shored.Events{
				L2Error: func(_ context.Context, _ string, err error) { failed <- err },
			}))
			defer c.Close()
			var value any = make(chan int)
			first := ctx
			if failure == "store" {
				var cancel context.CancelFunc
				first, cancel = context.WithCancel(ctx)
				cancel()
				value = 1
			}
			if err := c.Set(first, "k", value); err != nil {
				t.Fatal(err)
			}
			if err := receive(t, failed, "failed publication"); err == nil {
				t.Fatal("expected a publication error")
			}
			next := make(chan error, 1)
			go func() { next <- c.Set(ctx, "k", 2) }()
			if err := receive(t, next, "second write"); err != nil {
				t.Fatal(err)
			}
			e, ok, err := store.Get(ctx, "k")
			if err != nil || !ok || string(e.Value) != "2" {
				t.Fatalf("shared value = (%s, %t, %v), want 2", e.Value, ok, err)
			}
		})
	}
}

func TestL2PromotionCannotUndoMutation(t *testing.T) {
	ctx := context.Background()
	for _, op := range []string{"delete", "expire", "set"} {
		t.Run(op, func(t *testing.T) {
			store := &blockedRead{memoryStore: &memoryStore{}, gate: newGate()}
			writer := shored.New[int](shored.WithL2(store.memoryStore))
			if err := writer.Set(ctx, "k", 1); err != nil {
				t.Fatal(err)
			}
			c := shored.New[int](shored.WithL2(store))
			done := make(chan struct{})
			go func() {
				defer close(done)
				c.Get(ctx, "k")
			}()
			receive(t, store.started, "remote read")
			var err error
			switch op {
			case "delete":
				err = c.Delete(ctx, "k")
			case "expire":
				err = c.Expire(ctx, "k")
			case "set":
				err = c.Set(ctx, "k", 2)
			}
			close(store.release)
			if err != nil {
				t.Fatal(err)
			}
			receive(t, done, "remote read to finish")
			v, ok, err := c.Get(ctx, "k")
			if err != nil || ok != (op == "set") || ok && v != 2 {
				t.Errorf("after %s and late read: Get = (%d, %t, %v)", op, v, ok, err)
			}
		})
	}
}

type blockedDelete struct {
	*memoryStore
	*gate
}

func (s *blockedDelete) Delete(ctx context.Context, key string) error {
	close(s.started)
	<-s.release
	return s.memoryStore.Delete(ctx, key)
}

func TestL2SkipsPendingInvalidation(t *testing.T) {
	ctx := context.Background()
	store := &blockedDelete{&memoryStore{}, newGate()}
	c := shored.New[int](shored.WithL2(store))
	if err := c.Set(ctx, "k", 42); err != nil {
		t.Fatal(err)
	}
	deleted := make(chan error, 1)
	go func() { deleted <- c.Delete(ctx, "k") }()
	receive(t, store.started, "remote delete")
	if v, ok, err := c.Get(ctx, "k"); err != nil || ok {
		t.Errorf("Get during delete = (%d, %t, %v), want a miss", v, ok, err)
	}
	if v, err := c.GetOrLoad(ctx, "k", failingLoader); err != errDatabaseDown {
		t.Errorf("GetOrLoad during delete = (%d, %v), want the loader's error", v, err)
	}
	close(store.release)
	if err := receive(t, deleted, "delete completion"); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := c.Get(ctx, "k"); err != nil || ok {
		t.Errorf("hit after deletion = %t, error %v", ok, err)
	}
}

func TestL2KeepsRefreshAndFallbackPolicy(t *testing.T) {
	ctx := context.Background()
	for name, policy := range map[string]shored.CallOption{
		"fixed":         shored.WithRefreshAfter(0.5),
		"probabilistic": shored.WithProbabilisticRefresh(1),
	} {
		t.Run(name, func(t *testing.T) {
			store := &memoryStore{}
			clock := fakeclock.New(time.Unix(0, 0))
			writer := shored.New[int](shored.WithL2(store), shored.WithClock(clock))
			reader, log, finished := newLoggedCache(shored.WithClock(clock), shored.WithL2(store),
				shored.WithRand(func() float64 { return 0.1 }))
			loader := func(context.Context) (int, error) {
				clock.Advance(time.Second)
				return 42, nil
			}
			stale := shored.WithStaleIfError(12*time.Second, time.Minute)
			if _, err := writer.GetOrLoad(ctx, "k", loader, shored.WithTTL(10*time.Second), stale, policy); err != nil {
				t.Fatal(err)
			}
			if _, ok, err := reader.Get(ctx, "k"); err != nil || !ok {
				t.Fatalf("promotion: hit %t, %v", ok, err)
			}
			clock.Advance(9 * time.Second)
			if v, err := reader.GetOrLoad(ctx, "k", failingLoader, stale); err != nil || v != 42 {
				t.Fatalf("refresh hit = (%d, %v)", v, err)
			}
			if got := log.only("Refresh"); len(got) != 1 {
				t.Fatal("no refresh on promoted value")
			}
			receive(t, finished, "failed refresh")
			if got := log.only("BackgroundLoadError"); len(got) != 1 {
				t.Fatal("refresh did not reach the source")
			}
			clock.Advance(2 * time.Second)
			if v, err := reader.GetOrLoad(ctx, "k", failingLoader, stale); err != nil || v != 42 {
				t.Fatalf("fallback = (%d, %v), want 42", v, err)
			}
			receive(t, finished, "stale fallback")
			clock.Advance(time.Second + time.Nanosecond)
			if _, err := reader.GetOrLoad(ctx, "k", failingLoader, stale); err != errDatabaseDown {
				t.Fatalf("after original max age: %v, want loader error", err)
			}
			receive(t, finished, "failed load")
		})
	}
}

func TestCanceledL2ReadSkipsLoader(t *testing.T) {
	for _, op := range []string{"shutdown", "lifetime"} {
		t.Run(op, func(t *testing.T) {
			store := &blockedRead{memoryStore: &memoryStore{}, gate: newGate()}
			clock := fakeclock.New(time.Unix(0, 0))
			c, log, _ := newLoggedCache(shored.WithClock(clock), shored.WithL2(store))
			var called atomic.Bool
			got := getOrLoadAsync(context.Background(), c, "k", func(ctx context.Context) (int, error) {
				called.Store(true)
				return 0, ctx.Err()
			}, shored.WithLoadLifetime(time.Second))
			receive(t, store.started, "remote read")
			want := context.Canceled
			if op == "lifetime" {
				clock.Advance(time.Second)
				want = shored.ErrLoadTimeout
			} else {
				c.Close()
			}
			if r := receive(t, got, "canceled lookup"); r.err != want {
				t.Errorf("error = %v, want %v", r.err, want)
			}
			c.Close()
			receive(t, c.Done(), "shutdown")
			events := log.only("LoadSuccess", "LoadError", "BackgroundLoadSuccess", "BackgroundLoadError")
			if called.Load() || len(events) != 0 {
				t.Errorf("loader called %t, events %v, want neither", called.Load(), events)
			}
		})
	}
}

func TestL2PromotionKeepsDeadline(t *testing.T) {
	type item struct{ Name string }
	ctx := context.Background()
	clock := fakeclock.New(time.Unix(0, 0))
	store := &memoryStore{}
	writer := shored.New[item](shored.WithL2(store), shored.WithClock(clock),
		shored.WithDefaultTTLJitter(0.2), shored.WithRand(func() float64 { return 0.5 }))
	reader := shored.New[item](shored.WithL2(store), shored.WithClock(clock), shored.WithDefaultTTL(time.Hour))
	want := item{Name: "shared"}
	if err := writer.Set(ctx, "k", want, shored.WithTTL(10*time.Second)); err != nil {
		t.Fatal(err)
	}
	clock.Advance(8 * time.Second)
	for _, reader := range []*shored.Cache[item]{reader, reader, writer} {
		if got, ok, err := reader.Get(ctx, "k"); err != nil || !ok || got != want {
			t.Fatalf("Get = (%+v, %t, %v), want %+v", got, ok, err, want)
		}
	}
	clock.Advance(time.Second)
	if _, ok, err := reader.Get(ctx, "k"); err != nil || !ok || store.reads.Load() != 1 {
		t.Fatalf("at deadline: hit %t, error %v, reads %d, want local hit and one remote read", ok, err, store.reads.Load())
	}
	clock.Advance(time.Nanosecond)
	if _, ok, err := reader.Get(ctx, "k"); err != nil || ok || store.reads.Load() != 2 {
		t.Fatalf("after deadline: hit %t, error %v, reads %d, want miss after remote lookup", ok, err, store.reads.Load())
	}
}

// The first clock check after a lookup sees the inclusive deadline.
// Decoding and handing the value to the run takes us past that instant.
type crossingClock struct {
	*fakeclock.Clock
	cross atomic.Bool
}

func (c *crossingClock) Now() time.Time {
	now := c.Clock.Now()
	if c.cross.Swap(false) {
		c.Advance(time.Nanosecond)
	}
	return now
}

type crossingStore struct {
	memoryStore
	clock *crossingClock
}

func (s *crossingStore) Get(ctx context.Context, key string) (shored.L2Entry, bool, error) {
	e, ok, err := s.memoryStore.Get(ctx, key)
	s.clock.cross.Store(true)
	return e, ok, err
}

func TestL2ExpiresDuringPromotion(t *testing.T) {
	ctx := t.Context()
	clock := &crossingClock{Clock: fakeclock.New(time.Unix(1, 0))}
	store := &crossingStore{clock: clock}
	if err := store.Set(ctx, "k", shored.L2Entry{Value: []byte("1"), ExpiresAt: clock.Now()}); err != nil {
		t.Fatal(err)
	}
	c := shored.New[int](shored.WithL2(store), shored.WithClock(clock))
	defer c.Close()
	got, err := c.GetOrLoad(ctx, "k", func(context.Context) (int, error) { return 2, nil })
	if err != nil || got != 2 {
		t.Fatalf("GetOrLoad returned %d, %v; want fresh source value 2", got, err)
	}
	if got, ok, err := c.Get(ctx, "k"); err != nil || !ok || got != 2 || store.reads.Load() != 1 {
		t.Errorf("local Get = %d, %t, %v; remote reads = %d", got, ok, err, store.reads.Load())
	}
}

// Pause one caller between its initial lookup and its decision to use L2.
type pausedClock struct {
	*fakeclock.Clock
	pause atomic.Bool
	*gate
}

func (c *pausedClock) Now() time.Time {
	if c.pause.Swap(false) {
		close(c.started)
		<-c.release
	}
	return c.Clock.Now()
}

func TestGetUsesInterveningPromotion(t *testing.T) {
	ctx := t.Context()
	clock := &pausedClock{Clock: fakeclock.New(time.Unix(1, 0)), gate: newGate()}
	store := &memoryStore{}
	c := shored.New[int](shored.WithL2(store), shored.WithClock(clock), shored.WithCapacity(1))
	defer c.Close()
	if err := c.Set(ctx, "k", 1, shored.WithTTL(-time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := store.Set(ctx, "k", shored.L2Entry{Value: []byte("2"), ExpiresAt: clock.Now().Add(time.Minute)}); err != nil {
		t.Fatal(err)
	}
	check := func() {
		if v, ok, err := c.Get(ctx, "k"); err != nil || !ok || v != 2 {
			t.Errorf("Get = %d, %t, %v", v, ok, err)
		}
	}
	clock.pause.Store(true)
	done := make(chan struct{})
	go func() { defer close(done); check() }()
	receive(t, clock.started, "old deadline check")
	check()
	close(clock.release)
	receive(t, done, "second result")
	if n := store.reads.Load(); n != 1 {
		t.Errorf("issued %d reads for one promotion", n)
	}
}

func TestAlreadyCanceledGetStaysLocal(t *testing.T) {
	store := &memoryStore{}
	c := shored.New[int](shored.WithL2(store))
	if err := c.Set(t.Context(), "local", 7); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if v, ok, err := c.Get(ctx, "local"); err != nil || !ok || v != 7 {
		t.Errorf("local Get = %d, %t, %v", v, ok, err)
	}
	if _, ok, err := c.Get(ctx, "cold"); err != nil || ok {
		t.Errorf("cold Get = %t, %v", ok, err)
	}
	c.Close()
	receive(t, c.Done(), "outstanding lookups")
	if n := store.reads.Load(); n != 0 {
		t.Errorf("canceled caller started %d L2 reads", n)
	}
}

func TestAbandonedGetIsNotStoreFailure(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	store := &blockedRead{memoryStore: &memoryStore{}, gate: newGate()}
	reports := make(chan error, 1)
	c := shored.New[int](shored.WithL2(store), shored.WithSyncEvents(), shored.WithEvents(shored.Events{
		L2Error: func(_ context.Context, _ string, err error) { reports <- err },
	}))
	result := make(chan bool, 1)
	go func() {
		_, ok, err := c.Get(ctx, "k")
		result <- !ok && err == nil
	}()
	receive(t, store.started, "store read")
	cancel()
	if !receive(t, result, "canceled Get") {
		t.Error("canceled Get did not return a miss")
	}
	c.Close()
	receive(t, c.Done(), "store read to return")
	select {
	case err := <-reports:
		t.Errorf("unexpected store failure on cancellation: %v", err)
	default:
	}
}

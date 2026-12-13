package shored_test

import (
	"context"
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

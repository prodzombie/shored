package shored_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prodzombie/shored"
)

type notifiedStore struct {
	shored.L2Store
	messages chan shored.L2Notification
	deletes  atomic.Int32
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

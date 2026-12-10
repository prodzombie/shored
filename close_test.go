package shored

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestClosedCacheRejectsOperations(t *testing.T) {
	ctx := context.Background()
	events := 0
	record := func(context.Context, string) { events++ }
	c := New[int](WithSyncEvents(), WithEvents(Events{Hit: record, Miss: record, Set: record, Delete: record, Expire: record}))
	if err := c.Set(ctx, "key", 42); err != nil {
		t.Fatal(err)
	}
	events = 0
	c.Close()
	if v, ok, err := c.Get(ctx, "key"); v != 0 || ok || !errors.Is(err, ErrClosed) {
		t.Errorf("Get = (%d, %t, %v), want (0, false, ErrClosed)", v, ok, err)
	}
	loaded := false
	if v, err := c.GetOrLoad(ctx, "missing", func(context.Context) (int, error) { loaded = true; return 1, nil }); v != 0 || !errors.Is(err, ErrClosed) {
		t.Errorf("GetOrLoad = (%d, %v), want (0, ErrClosed)", v, err)
	}
	if loaded {
		t.Error("loader called after close")
	}
	if err := c.Set(ctx, "key", 99); !errors.Is(err, ErrClosed) {
		t.Errorf("Set error = %v, want ErrClosed", err)
	}
	if err := c.Delete(ctx, "key"); !errors.Is(err, ErrClosed) {
		t.Errorf("Delete error = %v, want ErrClosed", err)
	}
	if err := c.Expire(ctx, "key"); !errors.Is(err, ErrClosed) {
		t.Errorf("Expire error = %v, want ErrClosed", err)
	}
	if events != 0 {
		t.Errorf("got %d events after close, want none", events)
	}
	if e, ok := c.table.get("key"); !ok || e.value != 42 || !e.isFresh(c.clock.Now()) {
		t.Error("operations after close changed the stored entry")
	}
}

func TestCloseCancelsActiveLoader(t *testing.T) {
	c := New[int]()
	started, canceled, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	go c.GetOrLoad(context.Background(), "key", func(ctx context.Context) (int, error) {
		close(started)
		<-ctx.Done()
		close(canceled)
		<-release
		return 0, ctx.Err()
	})
	<-started
	c.Close()
	select {
	case <-canceled:
	case <-time.After(time.Second):
		t.Fatal("loader did not receive shutdown cancellation")
	}
	close(release)
}

func TestDoneWaitsForBackgroundLoader(t *testing.T) {
	c := New[int]()
	ctx, cancel := context.WithCancel(context.Background())
	started, release, returned := make(chan struct{}), make(chan struct{}), make(chan struct{})
	go func() {
		defer close(returned)
		c.GetOrLoad(ctx, "key", func(context.Context) (int, error) {
			close(started)
			<-release
			return 1, nil
		})
	}()
	<-started
	cancel()
	<-returned
	c.Close()
	select {
	case <-c.Done():
		t.Fatal("Done closed while background loader was running")
	default:
	}
	close(release)
	<-c.Done()
}

func TestDoneWaitsForAsyncHandler(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var c *Cache[int]
	c = New[int](WithEvents(Events{Hit: func(context.Context, string) {
		c.Close()
		close(entered)
		<-release
	}}))
	if err := c.Set(context.Background(), "key", 1); err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.Get(context.Background(), "key"); err != nil {
		t.Fatal(err)
	}
	<-entered
	select {
	case <-c.Done():
		t.Fatal("Done closed while handler was running")
	default:
	}
	close(release)
	<-c.Done()
}

func TestDoneWaitsForAdmittedCall(t *testing.T) {
	ctx := context.Background()
	entered, release, returned := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var c *Cache[int]
	c = New[int](WithSyncEvents(), WithEvents(Events{Hit: func(context.Context, string) {
		c.Close()
		close(entered)
		<-release
	}}))
	if err := c.Set(ctx, "key", 1); err != nil {
		t.Fatal(err)
	}
	done := c.Done()
	go func() { defer close(returned); c.Get(ctx, "key") }()
	<-entered
	select {
	case <-done:
		t.Fatal("Done closed before handler returned")
	default:
	}
	close(release)
	<-returned
	<-done
}

package shored

import (
	"context"
	"errors"
	"fmt"
	"sync"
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

func TestShutdownAcceptance(t *testing.T) {
	t.Run("rejected operations while handler is active and after completion", func(t *testing.T) {
		ctx := context.Background()
		entered, release := make(chan struct{}), make(chan struct{})
		var mu sync.Mutex
		events := 0
		record := func(context.Context, string) { mu.Lock(); events++; mu.Unlock() }
		c := New[int](WithEvents(Events{Hit: func(context.Context, string) { close(entered); <-release }, Miss: record, Set: record, Delete: record, Expire: record}), WithSyncEvents())
		if err := c.Set(ctx, "key", 42); err != nil {
			t.Fatal(err)
		}
		go c.Get(ctx, "key")
		<-entered
		var wg sync.WaitGroup
		for i := 0; i < 16; i++ {
			wg.Add(1)
			go func() { defer wg.Done(); c.Close() }()
		}
		wg.Wait()
		check := func() {
			if v, ok, err := c.Get(ctx, "key"); v != 0 || ok || !errors.Is(err, ErrClosed) {
				t.Errorf("Get = %v, %v, %v", v, ok, err)
			}
			for _, key := range []string{"key", "missing"} {
				v, err := c.GetOrLoad(ctx, key, func(context.Context) (int, error) { t.Error("loader called"); return 1, nil })
				if v != 0 || !errors.Is(err, ErrClosed) {
					t.Errorf("GetOrLoad = %v, %v", v, err)
				}
			}
			if !errors.Is(c.Set(ctx, "key", 2), ErrClosed) || !errors.Is(c.Delete(ctx, "key"), ErrClosed) || !errors.Is(c.Expire(ctx, "key"), ErrClosed) {
				t.Error("mutation was accepted")
			}
		}
		check()
		select {
		case <-c.Done():
			t.Fatal("Done closed during handler")
		default:
		}
		close(release)
		<-c.Done()
		c.Close()
		check()
		mu.Lock()
		defer mu.Unlock()
		if events != 1 {
			t.Errorf("got %d events, want only initial Set", events)
		}
	})
	t.Run("admitted miss registers after close", func(t *testing.T) {
		c := New[int]()
		entered, release := make(chan struct{}), make(chan struct{})
		result := make(chan error, 1)
		go func() {
			_, err := c.GetOrLoad(context.Background(), "key", func(ctx context.Context) (int, error) { return 0, ctx.Err() }, func(*callConfig) { close(entered); <-release })
			result <- err
		}()
		<-entered
		c.Close()
		select {
		case <-c.Done():
			t.Fatal("Done closed during admitted call")
		default:
		}
		close(release)
		if err := <-result; !errors.Is(err, context.Canceled) {
			t.Errorf("loader error = %v, want canceled", err)
		}
		<-c.Done()
	})
	t.Run("loader closes cache and cleanup precedes completion", func(t *testing.T) {
		c := New[int]()
		closed, release := make(chan struct{}), make(chan struct{})
		go c.GetOrLoad(context.Background(), "key", func(context.Context) (int, error) { c.Close(); close(closed); <-release; return 1, nil })
		<-closed
		select {
		case <-c.Done():
			t.Fatal("Done closed during cleanup")
		default:
		}
		close(release)
		<-c.Done()
	})
	for _, lifetime := range []time.Duration{0, time.Minute, -time.Nanosecond} {
		t.Run(fmt.Sprintf("loader and handler lifetime %v", lifetime), func(t *testing.T) {
			started, release, handler, finish := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
			onSuccess := func(context.Context, string) { close(handler); <-finish; panic("handler panic") }
			c := New[int](WithDefaultLoadLifetime(lifetime), WithEvents(Events{LoadSuccess: onSuccess, BackgroundLoadSuccess: onSuccess}))
			ctx, cancel := context.WithCancel(context.Background())
			returned := make(chan struct{})
			go func() {
				defer close(returned)
				c.GetOrLoad(ctx, "key", func(context.Context) (int, error) { close(started); <-release; return 1, nil })
			}()
			<-started
			if lifetime >= 0 {
				cancel()
			}
			<-returned
			c.Close()
			select {
			case <-c.Done():
				t.Fatal("Done closed during loader")
			default:
			}
			close(release)
			<-handler
			select {
			case <-c.Done():
				t.Fatal("Done closed during handler")
			default:
			}
			close(finish)
			<-c.Done()
			cancel()
		})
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

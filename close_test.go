package shored

import (
	"context"
	"errors"
	"testing"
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

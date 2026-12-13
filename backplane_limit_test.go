//go:build go1.25

package shored_test

import (
	"context"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prodzombie/shored"
)

func TestBackplaneBoundsRefreshBurst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		store := &blockedRead{memoryStore: &memoryStore{}, gate: newGate()}
		bus := &notifiedStore{L2Store: store}
		c := shored.New[int](shored.WithL2(bus))
		defer c.Close()
		replacement := shored.L2Entry{Value: []byte("2"), ExpiresAt: time.Now().Add(time.Minute)}
		for i := range 1000 {
			key := strconv.Itoa(i)
			if err := c.Set(ctx, key, 1); err != nil {
				t.Fatal(err)
			}
			if err := store.memoryStore.Set(ctx, key, replacement); err != nil {
				t.Fatal(err)
			}
			bus.notify(t, key, shored.L2Set)
		}
		synctest.Wait()
		if n := store.reads.Load(); n != 16 {
			t.Errorf("%d background reads in flight, want 16", n)
		}
		// A canceled caller only sees fresh local data.
		local, cancel := context.WithCancel(ctx)
		cancel()
		if v, ok, err := c.Get(local, "999"); ok || err != nil {
			t.Fatalf("last key still fresh: %d, %t, %v", v, ok, err)
		}
		close(store.release)
		synctest.Wait()
		if n := store.reads.Load(); n != 16 {
			t.Fatalf("after drain %d reads, want 16 without queued work", n)
		}
		if v, ok, err := c.Get(ctx, "999"); err != nil || !ok || v != 2 || store.reads.Load() != 17 {
			t.Errorf("demand = %d, %t, %v, reads = %d", v, ok, err, store.reads.Load())
		}
	})
}

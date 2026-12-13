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
	checkRefreshBurst(t, 16)
}

func TestBackplaneRefreshLimit(t *testing.T) {
	for _, limit := range []int{1, 23, 0, -1} {
		t.Run(strconv.Itoa(limit), func(t *testing.T) {
			checkRefreshBurst(t, int32(max(0, limit)), shored.WithBackplaneRefreshLimit(limit))
		})
	}
}

func checkRefreshBurst(t *testing.T, want int32, opts ...shored.Option) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		store := &blockedRead{memoryStore: &memoryStore{}, gate: newGate()}
		bus := &notifiedStore{L2Store: store}
		c := shored.New[int](append(opts, shored.WithL2(bus))...)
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
		if n := store.reads.Load(); n != want {
			t.Errorf("%d background reads in flight, want %d", n, want)
		}
		// A canceled caller only sees fresh local data.
		local, cancel := context.WithCancel(ctx)
		cancel()
		if v, ok, err := c.Get(local, "999"); ok || err != nil {
			t.Fatalf("last key still fresh: %d, %t, %v", v, ok, err)
		}
		close(store.release)
		synctest.Wait()
		if n := store.reads.Load(); n != want {
			t.Fatalf("after drain %d reads, want %d without queued work", n, want)
		}
		if v, ok, err := c.Get(ctx, "999"); err != nil || !ok || v != 2 || store.reads.Load() != want+1 {
			t.Errorf("demand = %d, %t, %v, reads = %d", v, ok, err, store.reads.Load())
		}
	})
}

//go:build go1.25

package shored_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prodzombie/shored"
)

type getResult struct {
	value int
	ok    bool
	err   error
}

func asyncGet(ctx context.Context, c *shored.Cache[int], key string) <-chan getResult {
	result := make(chan getResult, 1)
	go func() {
		v, ok, err := c.Get(ctx, key)
		result <- getResult{v, ok, err}
	}()
	return result
}

func TestConcurrentGetSharesLookup(t *testing.T) {
	for _, want := range []getResult{{value: 42, ok: true}, {}} {
		synctest.Test(t, func(t *testing.T) {
			ctx := t.Context()
			store := &blockedRead{memoryStore: &memoryStore{}, gate: newGate()}
			if want.ok {
				if err := store.memoryStore.Set(ctx, "k", shored.L2Entry{Value: []byte("42"), ExpiresAt: time.Now().Add(time.Minute)}); err != nil {
					t.Fatal(err)
				}
			}
			c := shored.New[int](shored.WithL2(store))
			defer c.Close()
			var calls [16]<-chan getResult
			for i := range calls {
				calls[i] = asyncGet(ctx, c, "k")
			}
			synctest.Wait()
			if n := store.reads.Load(); n != 1 {
				t.Errorf("overlapping Get calls issued %d reads, want 1", n)
			}
			close(store.release)
			for _, call := range calls {
				if got := <-call; got != want {
					t.Errorf("caller got %+v, want %+v", got, want)
				}
			}
			if v, ok, err := c.Get(ctx, "k"); (getResult{v, ok, err}) != want {
				t.Errorf("next Get = %d, %t, %v", v, ok, err)
			}
			wantReads := int32(1)
			if !want.ok {
				wantReads++
			}
			if n := store.reads.Load(); n != wantReads {
				t.Errorf("after next Get %d reads, want %d", n, wantReads)
			}
		})
	}
}

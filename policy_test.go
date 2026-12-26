package shored

import (
	"context"
	"strconv"
	"sync"
	"testing"
	"time"
)

func TestBoundedCacheAcceptance(t *testing.T) {
	const limit = 7
	c := New[int](WithCapacity(limit))
	check := func() {
		t.Helper()
		tbl := c.table
		tbl.mu.RLock()
		defer tbl.mu.RUnlock()
		seen := make(map[string]bool)
		for key, deadline := range tbl.policy.Residents() {
			e, ok := tbl.entries[key]
			if !ok || !e.expiresAt.Equal(deadline) || seen[key] {
				t.Errorf("inconsistent policy entry for %q", key)
			}
			seen[key] = true
		}
		if n := len(tbl.entries); n > limit || len(seen) != n {
			t.Errorf("entries %d, residents %d, limit %d", n, len(seen), limit)
		}
	}

	ctx := context.Background()
	var wg sync.WaitGroup
	for worker := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 300 {
				id := (i + worker*7) % 29
				key := strconv.Itoa(id)
				var err error
				switch (i + worker) % 5 {
				case 0:
					err = c.Set(ctx, key, id, WithTTL(time.Duration(id+1)*time.Second))
				case 1:
					var v int
					v, err = c.GetOrLoad(ctx, key, func(context.Context) (int, error) { return id, nil })
					if v != id {
						t.Errorf("GetOrLoad(%q) = %d, want %d", key, v, id)
					}
				case 2:
					err = c.Delete(ctx, key)
				case 3:
					err = c.Expire(ctx, key)
				case 4:
					v, ok, getErr := c.Get(ctx, key)
					err = getErr
					if ok && v != id {
						t.Errorf("Get(%q) = %d, want %d", key, v, id)
					}
				}
				if err != nil {
					t.Error(err)
				}
				check()
			}
		}()
	}
	wg.Wait()
	c.Close()
	<-c.Done()
	check()
}

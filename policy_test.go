package shored

import (
	"context"
	"strconv"
	"sync"
	"testing"
	"time"
)

func TestPolicyStoreDecidesAndUpdatesResidents(t *testing.T) {
	now := time.Unix(100, 0)
	later := now.Add(time.Hour)
	p := newPolicy(2)
	store := func(key string, deadline time.Time, force bool, want decision) {
		t.Helper()
		if got := p.Store(key, now, deadline, force); got != want {
			t.Fatalf("Store(%q) = %+v, want %+v", key, got, want)
		}
	}
	admit := decision{Admitted: true}
	store("", now, false, admit)
	store("b", later, false, admit)
	store("c", later, false, decision{})
	p.Record("c")
	store("c", later, false, decision{Admitted: true, Evicted: true, Victim: ""})
	store("b", later, false, admit)
	store("d", later, true, decision{Admitted: true, Evicted: true, Victim: "c"})
	p.Record("b")
	store("e", later, true, decision{Admitted: true, Evicted: true, Victim: "d"})
	p.Reschedule("b", now.Add(-time.Second))
	p.Record("b")
	store("f", later, false, decision{Admitted: true, Evicted: true, Victim: "b"})
}

func TestBoundedCacheAcceptance(t *testing.T) {
	const limit = 7
	c := New[int](WithCapacity(limit))
	check := func() {
		t.Helper()
		tbl := c.table
		tbl.mu.RLock()
		defer tbl.mu.RUnlock()
		p := tbl.policy
		n := len(tbl.entries)
		if n > limit || p.order.Len() != n || len(p.index) != n || len(p.expiry) != n {
			t.Errorf("entries %d, list %d, index %d, heap %d, limit %d", n, p.order.Len(), len(p.index), len(p.expiry), limit)
			return
		}
		for i, r := range p.expiry {
			e, ok := tbl.entries[r.key]
			if !ok || !e.expiresAt.Equal(r.deadline) || r.pos != i || p.index[r.key] != r || r.node.Value != r {
				t.Errorf("inconsistent indexes for %q at heap position %d", r.key, i)
			}
			if i > 0 && p.expiry.Less(i, (i-1)/2) {
				t.Errorf("deadline at %d precedes its parent", i)
			}
		}
		for node := p.order.Front(); node != nil; node = node.Next() {
			r := node.Value.(*resident)
			if p.index[r.key] != r || r.node != node {
				t.Errorf("stale recency node for %q", r.key)
			}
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

func TestSketchAgesAfterTenRequestsPerSlot(t *testing.T) {
	s := newSketch(16)
	for n := 1; n <= 240; n++ {
		s.record("hot")
		if n == 159 && s.estimate("hot") != 159 {
			t.Fatalf("before reset: got %d, want 159", s.estimate("hot"))
		}
		if (n == 160 || n == 240) && s.estimate("hot") != 80 {
			t.Fatalf("after %d requests: got %d, want 80", n, s.estimate("hot"))
		}
	}
}

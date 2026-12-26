package policy

import (
	"strconv"
	"testing"
	"time"
)

func TestPolicyStoreDecidesAndUpdatesResidents(t *testing.T) {
	now := time.Unix(100, 0)
	later := now.Add(time.Hour)
	p := New(2)
	store := func(key string, deadline time.Time, force bool, want Decision) {
		t.Helper()
		if got := p.Store(key, now, deadline, force); got != want {
			t.Fatalf("Store(%q) = %+v, want %+v", key, got, want)
		}
	}
	admit := Decision{Admitted: true}
	store("", now, false, admit)
	store("b", later, false, admit)
	store("c", later, false, Decision{})
	p.Record("c")
	store("c", later, false, Decision{Admitted: true, Evicted: true, Victim: ""})
	store("b", later, false, admit)
	store("d", later, true, Decision{Admitted: true, Evicted: true, Victim: "c"})
	p.Record("b")
	store("e", later, true, Decision{Admitted: true, Evicted: true, Victim: "d"})
	p.Reschedule("b", now.Add(-time.Second))
	p.Record("b")
	store("f", later, false, Decision{Admitted: true, Evicted: true, Victim: "b"})
}

func TestApplyCountsRequestsButOnlyTouchesTheOriginalResident(t *testing.T) {
	for _, tc := range []struct {
		name        string
		hit, remove bool
		want        string
	}{
		{"miss", false, false, "b"},
		{"removed and reinserted", true, true, "b"},
		{"overwritten in place", true, false, "a"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := New(2)
			now := time.Unix(100, 0)
			if tc.hit {
				p.Store("a", now, now, false)
			}
			a := p.Capture("a")
			if tc.remove {
				p.Remove("a")
			}
			p.Store("a", now, now, false)
			p.Store("b", now, now, false)
			p.Apply(a)
			if got := p.freq.estimate("a"); got != 1 {
				t.Errorf("frequency(a) = %d, want 1", got)
			}
			if got := p.order.Front().Value.(*resident).key; got != tc.want {
				t.Errorf("most recent = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestPolicyIndexesStayInSync(t *testing.T) {
	p := New(7)
	now := time.Unix(100, 0)
	for i := range 300 {
		key := strconv.Itoa(i % 13)
		deadline := now.Add(time.Duration(i%11) * time.Second)
		switch i % 5 {
		case 0:
			p.Remove(strconv.Itoa((i + 12) % 13))
		case 1:
			p.Record(key)
		case 2:
			p.Store(key, now, deadline, true)
			p.Reschedule(key, time.Time{})
		default:
			p.Store(key, now, deadline, i%5 == 3)
		}
		n := len(p.index)
		if n > p.capacity || p.order.Len() != n || len(p.expiry) != n {
			t.Fatalf("step %d: index %d, list %d, heap %d", i, n, p.order.Len(), len(p.expiry))
		}
		for j, r := range p.expiry {
			if r.pos != j || p.index[r.key] != r || r.node.Value != r {
				t.Fatalf("step %d: inconsistent indexes for %q at heap position %d", i, r.key, j)
			}
			if j > 0 && p.expiry.Less(j, (j-1)/2) {
				t.Fatalf("step %d: deadline at %d precedes its parent", i, j)
			}
		}
		for node := p.order.Front(); node != nil; node = node.Next() {
			r := node.Value.(*resident)
			if p.index[r.key] != r || r.node != node {
				t.Fatalf("step %d: stale recency node for %q", i, r.key)
			}
		}
	}
}

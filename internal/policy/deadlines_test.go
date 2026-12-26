package policy

import (
	"testing"
	"time"
)

func TestEarliestDeadlineWinsOnlyAfterExpiry(t *testing.T) {
	p := New(3)
	now := time.Unix(100, 0)
	p.Store("oldest", now, now, true)
	p.Store("renewed", now, now, true)
	p.Store("first", now, now.Add(time.Second), true)
	p.Reschedule("renewed", now.Add(time.Hour))
	p.Reschedule("oldest", now.Add(2*time.Second))
	if d := p.Store("new", now.Add(time.Second), now.Add(time.Hour), false); d.Admitted {
		t.Fatalf("admitted at inclusive deadline: %+v", d)
	}
	d := p.Store("new", now.Add(3*time.Second), now.Add(time.Hour), false)
	if d != (Decision{Admitted: true, Evicted: true, Victim: "first"}) {
		t.Fatalf("expected earliest expired key to give way, got %+v", d)
	}
}

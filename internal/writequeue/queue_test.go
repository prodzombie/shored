package writequeue

import "testing"

func TestOnlyTheLastReleaseClearsTheKey(t *testing.T) {
	q := New()
	first := q.Reserve("a")
	second := q.Reserve("a")
	third := q.Reserve("a")
	other := q.Reserve("b")
	if !first.Pending() || !q.Pending("a") || !q.Pending("b") {
		t.Fatal("missing reservation")
	}
	if first.previous != nil || other.previous != nil || second.previous != first.done || third.previous != second.done {
		t.Fatal("a reservation must follow only the previous write for its own key")
	}
	other.Wait()
	q.Release(other)
	if q.Pending("b") || !q.Pending("a") {
		t.Fatal("releasing b must leave only a pending")
	}
	first.Wait()
	q.Release(first)
	second.Wait()
	q.Release(second)
	if !q.Pending("a") {
		t.Fatal("the third write is still pending")
	}
	third.Wait()
	q.Release(third)
	if q.Pending("a") || len(q.tails) != 0 {
		t.Fatal("drained queue retained keys")
	}
	next := q.Reserve("a")
	if next.previous != nil {
		t.Fatal("new write inherited a drained predecessor")
	}
	q.Release(next)
}

func TestEmptyReservationDoesNothing(t *testing.T) {
	q := New()
	first := q.Reserve("")
	var empty Reservation
	if empty.Pending() {
		t.Fatal("empty reservation was queued")
	}
	empty.Wait()
	q.Release(empty)
	if !q.Pending("") {
		t.Fatal("empty reservation released the empty key")
	}
	q.Release(first)
}

package writequeue

// Reservation is one pending outbound publication for a key. Its zero value
// is not queued and is safe to wait on and release.
type Reservation struct {
	key      string
	previous <-chan struct{}
	done     chan struct{}
}

// Pending reports whether r was reserved.
func (r Reservation) Pending() bool { return r.done != nil }

// Wait blocks until the reservation before r for the same key has finished.
func (r Reservation) Wait() {
	if r.previous != nil {
		<-r.previous
	}
}

// Queue preserves per-key publication order while letting unrelated keys
// progress independently. Its methods do not synchronize themselves: callers
// must hold a common lock around Reserve, Pending and Release, and must not
// hold that lock in Wait.
type Queue struct {
	tails map[string]chan struct{}
}

// New returns an empty Queue.
func New() *Queue {
	return &Queue{tails: make(map[string]chan struct{})}
}

// Reserve adds a publication for key behind its current tail.
func (q *Queue) Reserve(key string) Reservation {
	if q.tails == nil {
		q.tails = make(map[string]chan struct{})
	}
	r := Reservation{key: key, previous: q.tails[key], done: make(chan struct{})}
	q.tails[key] = r.done
	return r
}

// Pending reports whether key has an unfinished publication.
func (q *Queue) Pending(key string) bool { return q.tails[key] != nil }

// Release completes r and removes key when r is still its tail.
func (q *Queue) Release(r Reservation) {
	if r.done == nil {
		return
	}
	if q.tails[r.key] == r.done {
		delete(q.tails, r.key)
	}
	close(r.done)
}

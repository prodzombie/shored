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

// Queue orders writes per key. Hold the table lock for Reserve, Pending
// and Release. Wait for predecessors only after unlocking the table.
type Queue struct {
	tails map[string]chan struct{}
}

func New() *Queue {
	return &Queue{}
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

// Release wakes the next writer. Call it once after Wait, even on failure.
func (q *Queue) Release(r Reservation) {
	if r.done == nil {
		return
	}
	if q.tails[r.key] == r.done {
		delete(q.tails, r.key)
	}
	close(r.done)
}

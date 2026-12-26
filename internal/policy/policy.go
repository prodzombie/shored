package policy

import (
	"container/heap"
	"container/list"
	"iter"
	"time"
)

// Policy tracks which keys occupy a bounded cache. The caller must protect it
// with the same lock as the cache entries.
type Policy struct {
	capacity int
	order    list.List
	index    map[string]*resident
	expiry   deadlines
	freq     sketch
}

// New creates a policy for a positive capacity.
func New(capacity int) *Policy {
	return &Policy{capacity: capacity, index: make(map[string]*resident), freq: newSketch(capacity)}
}

// Decision reports whether the write took a slot and which key, if any,
// gave it up. Victim may be empty even when Evicted is true.
type Decision struct {
	Admitted bool
	Evicted  bool
	Victim   string
}

// Store updates the indexes if the key is admitted. Expired keys give way
// first. Otherwise a new key must beat the least recent key's frequency
// unless force is set.
func (p *Policy) Store(key string, now, deadline time.Time, force bool) Decision {
	victim, ok := p.admit(key, now, force)
	if !ok {
		return Decision{}
	}
	d := Decision{Admitted: true}
	if victim != nil {
		d.Evicted, d.Victim = true, victim.key
		p.Remove(victim.key)
	}
	p.upsert(key, deadline)
	return d
}

func (p *Policy) admit(key string, now time.Time, force bool) (victim *resident, ok bool) {
	if p.order.Len() < p.capacity || p.index[key] != nil {
		return nil, true
	}
	if oldest := p.expiry[0]; oldest.deadline.Before(now) {
		return oldest, true
	}
	victim = p.order.Back().Value.(*resident)
	return victim, force || p.freq.estimate(key) > p.freq.estimate(victim.key)
}

// Record counts one request, including misses, and marks a hit as recent.
func (p *Policy) Record(key string) {
	p.freq.record(key)
	if r := p.index[key]; r != nil {
		p.order.MoveToFront(r.node)
	}
}

// Access identifies the resident seen by a read whose recording is deferred.
type Access struct {
	key    string
	atRead *resident
}

func (p *Policy) Capture(key string) Access {
	return Access{key: key, atRead: p.index[key]}
}

// Apply counts the request but only updates recency if the original
// resident still occupies the key.
func (p *Policy) Apply(a Access) {
	p.freq.record(a.key)
	if a.atRead != nil && p.index[a.key] == a.atRead {
		p.order.MoveToFront(a.atRead.node)
	}
}

// Residents yields keys and deadlines from most to least recently used.
// The caller must hold the read lock throughout iteration.
func (p *Policy) Residents() iter.Seq2[string, time.Time] {
	return func(yield func(string, time.Time) bool) {
		for node := p.order.Front(); node != nil; node = node.Next() {
			r := node.Value.(*resident)
			if !yield(r.key, r.deadline) {
				return
			}
		}
	}
}

func (p *Policy) upsert(key string, deadline time.Time) {
	if r := p.index[key]; r != nil {
		p.order.MoveToFront(r.node)
		p.Reschedule(key, deadline)
		return
	}
	r := &resident{key: key, deadline: deadline}
	r.node = p.order.PushFront(r)
	p.index[key] = r
	heap.Push(&p.expiry, r)
}

// Reschedule changes an existing resident's deadline without touching recency.
func (p *Policy) Reschedule(key string, deadline time.Time) {
	r := p.index[key]
	r.deadline = deadline
	heap.Fix(&p.expiry, r.pos)
}

func (p *Policy) Remove(key string) {
	if r := p.index[key]; r != nil {
		p.order.Remove(r.node)
		heap.Remove(&p.expiry, r.pos)
		delete(p.index, key)
	}
}

type resident struct {
	key      string
	node     *list.Element
	deadline time.Time
	pos      int
}

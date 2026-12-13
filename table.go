package shored

import (
	"context"
	"sync"
	"time"
)

// table holds the cache's entries and its loader runs in progress behind one
// lock. Every step that must see both maps at once is a single method, so
// each such step is atomic by construction.
type table[V any] struct {
	mu         sync.RWMutex
	entries    map[string]entry[V]
	runs       map[string]*run[V]
	policy     *policy
	promotions map[string]*promotion[V]
	writes     map[string]chan struct{}
}

// registration is the part of a run the table keeps track of. Unlike the
// rest of a run, it changes while the run is shared, so it is read and
// written only by the table's methods, under the table's lock.
type registration struct {
	// waiters counts the callers waiting for the run.
	waiters int

	// superseded is set when the key is written while the run is in
	// progress, or when the run is unregistered before it finishes. Its
	// result then goes to its callers but is not stored, so the newer write
	// is kept.
	superseded bool
}

func newTable[V any]() *table[V] {
	return &table[V]{
		entries: make(map[string]entry[V]),
		runs:    make(map[string]*run[V]),
	}
}

// get records one access per Get or GetOrLoad. The recheck in acquire
// must not count the same request a second time.
func (t *table[V]) get(key string) (entry[V], bool) {
	if t.policy != nil {
		t.mu.Lock()
		defer t.mu.Unlock()
		t.policy.freq.record(key)
		t.policy.touch(key)
		return t.lookup(key)
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.lookup(key)
}

// One in-flight L2 read per key. A mutation retires the registration
// without changing the answer for callers already waiting on it.
type promotion[V any] struct {
	read    syncRead[V]
	readers int
	cancel  context.CancelFunc // A peer refresh belongs to the subscription, so this is nil.
	retry   bool
}

func (p *promotion[V]) fromPeer() bool { return p.cancel == nil }

// A promotion may have finished since get. Recheck under the same lock
// as joining, without recording a second access. Only the first reader
// receives a context for starting the lookup.
func (t *table[V]) beginPromotion(ctx context.Context, now time.Time, key string) (local entry[V], pending *promotion[V], start context.Context) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if e, ok := t.lookup(key); ok && e.isFresh(now) {
		return e, nil, nil
	}
	if p := t.promotions[key]; p != nil {
		if !p.fromPeer() {
			p.readers++
		}
		return local, p, nil
	}
	p := t.newPromotion(key)
	readCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	p.cancel, p.readers = cancel, 1
	return local, p, readCtx
}

// Unregister the last reader's lookup before canceling it. A later
// caller may already be reading the same key after a mutation.
func (t *table[V]) leavePromotion(key string, p *promotion[V]) {
	if p.fromPeer() {
		return
	}
	t.mu.Lock()
	p.readers--
	last := p.readers == 0
	if last && t.promotions[key] == p {
		delete(t.promotions, key)
	}
	t.mu.Unlock()
	if last {
		p.cancel()
	}
}

// An interrupted worker cannot perform a requested retry. A later
// caller may already have registered a different read for this key.
func (t *table[V]) abandonPromotion(key string, p *promotion[V]) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.promotions[key] == p {
		delete(t.promotions, key)
	}
}

func (t *table[V]) newPromotion(key string) *promotion[V] {
	if t.promotions == nil {
		t.promotions = make(map[string]*promotion[V])
	}
	p := &promotion[V]{read: syncRead[V]{done: make(chan struct{})}}
	t.promotions[key] = p
	return p
}

// finishPromotion reports whether a newer notification requires another
// read. A local mutation retires p altogether.
func (t *table[V]) finishPromotion(now time.Time, key string, p *promotion[V], e entry[V], found bool) (retry bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.promotions[key] != p {
		return false
	}
	if p.retry {
		p.retry = false
		return true
	}
	delete(t.promotions, key)
	if found && e.isFresh(now) {
		if old, ok := t.entries[key]; !ok || !old.isFresh(now) {
			t.store(now, key, e, false)
		}
	}
	return false
}

// set stores e for key, superseding any run in progress for key.
func (t *table[V]) set(now time.Time, key string, e entry[V]) publication {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.store(now, key, e, true)
	if r, ok := t.runs[key]; ok {
		r.reg.superseded = true
	}
	return t.enqueue(key)
}

// remove deletes the entry for key, superseding any run in progress for key.
func (t *table[V]) remove(key string) publication {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.discard(key)
	return t.enqueue(key)
}

// Deletion and eviction both retire the entry and prevent a pending
// refresh or stale fallback from putting it back. The caller holds mu.
func (t *table[V]) discard(key string) {
	delete(t.promotions, key)
	if t.policy != nil {
		t.policy.remove(key)
	}
	delete(t.entries, key)
	if r, ok := t.runs[key]; ok {
		r.reg.superseded = true
	}
}

// expire makes the entry for key stale while keeping its max age,
// and supersedes any run in progress for key.
func (t *table[V]) expire(key string) publication {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.markStale(key)
	return t.enqueue(key)
}

func (t *table[V]) markStale(key string) {
	delete(t.promotions, key)
	if e, ok := t.entries[key]; ok {
		// The zero time is before any real time, so the value is stale
		// from now on, even at the instant Expire is called.
		e.expiresAt = time.Time{}
		t.entries[key] = e
		if t.policy != nil {
			t.policy.reschedule(key, e.expiresAt)
		}
	}
	if r, ok := t.runs[key]; ok {
		r.reg.superseded = true
	}
}

// acquire returns the value for fresh's key if it is fresh at now. Otherwise
// it returns the run in progress for that key or, if there is none, registers
// fresh as the new run, reporting whether it started it. fresh is fully set
// up before any other caller can see it.
//
// A hit on a value that is due for an eager refresh also registers fresh, with
// no caller waiting on it, and reports both hit and started, unless a run is
// already in progress for key.
//
// Checking for a value and joining or starting a run must be one step: a run
// that finished in between would otherwise go unnoticed and the loader would
// be called a second time.
func (t *table[V]) acquire(now time.Time, fresh *run[V], draw float64) (value V, hit bool, r *run[V], started bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	key := fresh.key
	e, found := t.lookup(key)
	if found && e.isFresh(now) {
		if _, running := t.runs[key]; running || !e.isDue(now, draw) {
			return e.value, true, nil, false
		}
		fresh.asRefreshOf(e)
		t.runs[key] = fresh
		return e.value, true, fresh, true
	}
	if r, ok := t.runs[key]; ok {
		r.reg.waiters++
		return value, false, r, false
	}
	fresh.asLoadOver(e, found)
	if p := t.promotions[key]; p != nil && p.fromPeer() {
		fresh.pending = &p.read
	}
	fresh.reg.waiters = 1
	t.runs[key] = fresh
	return value, false, fresh, true
}

// leave records that a caller stopped waiting for r before its result. When
// the last one leaves a run that cancels when abandoned, r is abandoned, so
// the next caller starts a new run. It reports whether it abandoned r: the
// caller must then cancel r's loader.
//
// Counting the caller out and abandoning r must be one step: a caller
// arriving in between would join a run that is about to be cancelled.
func (t *table[V]) leave(r *run[V]) (abandoned bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	r.reg.waiters--
	if r.reg.waiters == 0 && r.cfg.cancelWhenAbandoned {
		t.unregister(r)
		return true
	}
	return false
}

// complete ends r, storing e first when store is true and r was not
// superseded by a newer write. It reports whether it stored e, and whether r
// completed in the background, with no caller waiting for it any more.
//
// Storing the value and removing the run must be one step: a caller arriving
// in between would find neither and call the loader again.
func (t *table[V]) complete(now time.Time, r *run[V], e entry[V], store bool) (stored, background bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	background = r.reg.waiters == 0
	stored = store && !r.reg.superseded && t.store(now, r.key, e, false)
	// A run that was abandoned may finish after a newer run started for the
	// same key: only remove the registration if it is still r's.
	if t.runs[r.key] == r {
		delete(t.runs, r.key)
	}
	return stored, background
}

// Reserve the next write while the local mutation is still under the
// table lock. Only the tail of each busy key is retained. The actual
// store calls and any wait for a predecessor happen outside the lock.
type publication struct {
	previous <-chan struct{}
	done     chan struct{}
}

// A conditional write must win in L2 before its value is visible locally.
// Keep the run joinable during the store call. Later local writes still
// supersede it and enqueue behind it.
func (t *table[V]) reserveWrite(r *run[V]) publication {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.runs[r.key] != r || r.reg.superseded {
		return publication{}
	}
	return t.enqueue(r.key)
}

func (t *table[V]) enqueue(key string) publication {
	if t.writes == nil {
		return publication{}
	}
	w := publication{previous: t.writes[key], done: make(chan struct{})}
	t.writes[key] = w.done
	return w
}

func (t *table[V]) writing(key string) bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.writes[key] != nil
}

func (t *table[V]) published(key string, w publication) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.writes[key] == w.done {
		delete(t.writes, key)
	}
	close(w.done)
}

// isBackground reports whether a late loader return should be reported as a
// background completion.
func (t *table[V]) isBackground(r *run[V]) bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return r.reg.waiters == 0
}

// unregister removes an abandoned run so the next caller starts a new one.
// Its result must not overwrite a newer entry. The caller holds the lock.
func (t *table[V]) unregister(r *run[V]) {
	if t.runs[r.key] == r {
		delete(t.runs, r.key)
	}
	r.reg.superseded = true
}

// storeWhileRunning stores e only while r is still the run in progress for
// its key and was not superseded: neither r's fresh value, if it finished in
// the meantime, nor a newer write may be overwritten.
func (t *table[V]) storeWhileRunning(now time.Time, r *run[V], e entry[V]) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.runs[r.key] == r && !r.reg.superseded {
		t.store(now, r.key, e, false)
	}
}

// lookup checks for a value without updating the policy.
// The caller must hold the lock, for reading at least.
func (t *table[V]) lookup(key string) (entry[V], bool) {
	e, ok := t.entries[key]
	return e, ok
}

// store inserts or replaces the entry for key. Every write of a new value
// goes through it, so there is one place that sees each key being added.
// expire does not: it only changes when an existing value expires.
// The caller must hold the lock.
func (t *table[V]) store(now time.Time, key string, e entry[V], force bool) bool {
	if p := t.policy; p != nil {
		victim, ok := p.admit(key, now, force)
		if !ok {
			return false
		}
		if victim != nil {
			t.discard(victim.key)
		}
		p.store(key, e.expiresAt)
	}
	delete(t.promotions, key)
	t.entries[key] = e
	return true
}

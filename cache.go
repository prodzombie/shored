// Package shored is a typed in-memory cache.
package shored

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"time"
)

// ErrLoadTimeout is returned by GetOrLoad when the loader takes longer
// than the call's timeout (WithTimeout) or than the load's lifetime
// (WithLoadLifetime).
var ErrLoadTimeout = errors.New("shored: load timed out")

// ErrClosed is returned when an operation is called on a closed cache.
var ErrClosed = errors.New("shored: cache closed")

// defaultTTL is how long a value stays in the cache when no TTL is given.
const defaultTTL = 30 * time.Second

// defaultLoadLifetime is how long a loader run can keep its key busy when no
// lifetime is given.
const defaultLoadLifetime = time.Minute

// Cache stores values of type V under string keys.
// It is safe for concurrent use by multiple goroutines.
type Cache[V any] struct {
	// config is embedded, so its fields read as the cache's own: c.clock,
	// c.emit. It is not changed after New returns.
	config

	table   *table[V]
	mu      sync.Mutex
	closed  bool
	active  int
	done    chan struct{}
	loaders map[*run[V]]struct{}
	l2Done  <-chan struct{}
	stopL2  context.CancelFunc
}

// Close begins shutdown, rejects new operations and requests cancellation of
// active loaders and shared L2 reads. It does not wait for admitted work,
// so it is safe to call from a loader or event handler. Calls to Close
// may be repeated concurrently.
func (c *Cache[V]) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.closed {
		c.closed = true
		if c.stopL2 != nil {
			c.stopL2()
		}
		for r := range c.loaders {
			r.cancel()
		}
		if c.active == 0 {
			close(c.done)
		}
	}
}

func (c *Cache[V]) registerLoader(r *run[V]) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		r.cancel()
	}
	if c.loaders == nil {
		c.loaders = make(map[*run[V]]struct{})
	}
	c.loaders[r] = struct{}{}
}

func (c *Cache[V]) unregisterLoader(r *run[V]) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.loaders, r)
}

// Done closes after Close has been called and all admitted operations,
// loaders, peer subscriptions, refreshes and event handlers have returned.
// The owner can wait for it before releasing resources used by that work.
// A loader or handler must return for shutdown to finish, so it must never
// wait on Done itself. Callbacks own any goroutines they start.
func (c *Cache[V]) Done() <-chan struct{} { return c.done }

func (c *Cache[V]) admit() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return false
	}
	c.active++
	return true
}

func (c *Cache[V]) leaveCall() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.active--
	if c.closed && c.active == 0 {
		close(c.done)
	}
}

func (c *Cache[V]) hold() {
	c.mu.Lock()
	c.active++
	c.mu.Unlock()
}

// New returns an empty cache.
func New[V any](opts ...Option) *Cache[V] {
	cfg := config{
		clock: realClock{}, rand: rand.Float64,
		defaultTTL: defaultTTL, defaultLoadLifetime: defaultLoadLifetime,
		backplaneRefreshLimit: 16,
	}
	for _, opt := range opts {
		opt(&cfg)
	}
	c := &Cache[V]{config: cfg, table: newTable[V](), done: make(chan struct{})}
	if cfg.capacity > 0 {
		c.table.policy = newPolicy(cfg.capacity)
	}
	c.emit.hold = c.hold
	c.emit.release = c.leaveCall
	if cfg.l2 != nil {
		c.table.writes = make(map[string]chan struct{})
		ctx, cancel := context.WithCancel(context.Background())
		c.l2Done, c.stopL2 = ctx.Done(), cancel
		if bus, ok := c.l2.(L2Backplane); ok {
			c.listen(ctx, bus)
		}
	}
	return c
}

// Set stores value under key, replacing any previous value.
func (c *Cache[V]) Set(ctx context.Context, key string, value V, opts ...CallOption) error {
	if !c.admit() {
		return ErrClosed
	}
	defer c.leaveCall()
	cfg := c.resolve(opts)
	now := c.clock.Now()
	e := c.newEntry(now, value, cfg)
	w := c.table.set(now, key, e)
	if c.l2 != nil {
		_, err := c.writeL2(ctx, key, w, &e, "")
		c.emit.l2Error(ctx, key, "set", err)
	}
	c.emit.set(ctx, key)
	return nil
}

// Delete removes the value stored under key. Deleting a missing key does nothing.
func (c *Cache[V]) Delete(ctx context.Context, key string) error {
	if !c.admit() {
		return ErrClosed
	}
	defer c.leaveCall()
	w := c.table.remove(key)
	if c.l2 != nil {
		op, err := c.invalidateL2(ctx, key, w, L2Delete)
		c.emit.l2Error(ctx, key, op, err)
	}
	c.emit.delete(ctx, key)
	return nil
}

// Expire makes the value stored under key a miss, while keeping it available
// as a stale fallback until its max age ends.
func (c *Cache[V]) Expire(ctx context.Context, key string) error {
	if !c.admit() {
		return ErrClosed
	}
	defer c.leaveCall()
	w := c.table.expire(key)
	if c.l2 != nil {
		op, err := c.invalidateL2(ctx, key, w, L2Expire)
		c.emit.l2Error(ctx, key, op, err)
	}
	c.emit.expire(ctx, key)
	return nil
}

// Get returns the value stored under key and reports whether it was found.
// A value is found until the instant its TTL ends, inclusive.
// With L2, overlapping Get calls on a local miss share a lookup per key.
// Canceling ctx while waiting returns a miss. Other callers keep waiting.
func (c *Cache[V]) Get(ctx context.Context, key string) (V, bool, error) {
	if !c.admit() {
		var zero V
		return zero, false, ErrClosed
	}
	defer c.leaveCall()
	e, ok := c.table.get(key)
	if c.l2 != nil && (!ok || !e.isFresh(c.clock.Now())) {
		e, ok = c.getL2(ctx, key)
	}
	if !ok || !e.isFresh(c.clock.Now()) {
		c.emit.miss(ctx, key)
		var zero V
		return zero, false, nil
	}
	c.emit.hit(ctx, key)
	return e.value, true, nil
}

// Loader produces the value for a key that is missing from the cache.
type Loader[V any] func(ctx context.Context) (V, error)

// GetOrLoad returns the value stored under key or, on a miss, the value produced by loader.
//
// Concurrent misses on the same key share a single loader call, and every
// caller receives its result. The run belongs to the caller that started it:
// only its loader is called, and only its options set how long the value is
// stored, how long the run can last, whether it completes in the background,
// and which stale fallback is stored when the loader fails. Each caller
// applies its own timeouts and stale-if-error to what it returns.
func (c *Cache[V]) GetOrLoad(ctx context.Context, key string, loader Loader[V], opts ...CallOption) (V, error) {
	if !c.admit() {
		var zero V
		return zero, ErrClosed
	}
	defer c.leaveCall()
	// A hit that starts nothing needs no run: it is checked first, so it does
	// not pay for preparing one. Anything else goes through acquire, which
	// checks again under the lock.
	e, found := c.table.get(key)
	now := c.clock.Now()
	draw := 1.0 // No sample can trigger a refresh on an unseen value.
	if found && e.isFresh(now) {
		if e.refreshScale > 0 {
			draw = c.rand()
		}
		if !e.isDue(now, draw) {
			c.emit.hit(ctx, key)
			return e.value, nil
		}
	}
	cfg := c.resolve(opts)

	fresh, loaderCtx := newRun[V](ctx, key, cfg)
	v, hit, r, started := c.table.acquire(c.clock.Now(), fresh, draw)
	if started {
		c.registerLoader(r)
		c.start(loaderCtx, r, loader)
	} else {
		fresh.cancel() // fresh was not used.
	}
	if hit {
		// A hit that started a run refreshes the value eagerly: the caller
		// returns the value it found and does not wait.
		c.emit.hit(ctx, key)
		if started {
			c.emit.refresh(ctx, key)
		}
		return v, nil
	}
	// Joining a run is a miss too: there was no value for this caller.
	c.emit.miss(ctx, key)
	if !started && c.onJoin != nil {
		c.onJoin()
	}
	return c.await(ctx, r, cfg)
}

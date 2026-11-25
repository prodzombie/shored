package shored

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// ErrFactoryTimeout is returned by GetOrSet when the factory takes longer
// than the call's hard timeout.
var ErrFactoryTimeout = errors.New("shored: factory timed out")

// alreadyExpired is closed, so receiving from it never blocks: it stands in
// for the timer of a timeout that is negative, and so expired from the start.
var alreadyExpired = func() <-chan time.Time {
	ch := make(chan time.Time)
	close(ch)
	return ch
}()

// Factory produces the value for a key that is missing from the cache.
type Factory[V any] func(ctx context.Context) (V, error)

// run is one factory call in progress for a key. Callers that miss on the
// same key while it runs wait for its result instead of calling their own
// factory. value and err are written before done is closed and only read after.
type run[V any] struct {
	done  chan struct{}
	value V
	err   error

	// stale is the expired entry found when the run started, if any. It is
	// the fallback used by stale-if-error when the factory fails.
	stale    entry[V]
	hasStale bool

	// superseded is set, under the table's lock, when the key is written
	// while r runs. r's result then goes to its callers but is not stored,
	// so the newer write is kept.
	superseded bool

	// released guards closing done: both the factory finishing and the run's
	// lifetime ending try to release r, and only the first one counts.
	released sync.Once

	// lifetime, if set, ends r when it fires. It is created before the
	// factory starts and stopped by finish before r is released, so no
	// caller sees it still pending once it has its answer.
	lifetime Timer

	// cancel cancels the factory's context. noBackgroundCompletion means a
	// caller that stops waiting cancels it. Both are set before r is
	// registered, so every caller sees them.
	cancel                 context.CancelFunc
	noBackgroundCompletion bool

	// waiters counts the callers waiting for r, under the table's lock.
	waiters int

	// eager is set, before r is registered, when a hit started r to refresh
	// stale, a value that was still fresh.
	eager bool
}

// release records the result every caller waiting on r receives, and wakes
// them. Only the first call has an effect.
func (r *run[V]) release(v V, err error) {
	r.released.Do(func() {
		r.value, r.err = v, err
		close(r.done)
	})
}

// GetOrSet returns the value stored under key or, on a miss, the value produced by factory.
//
// Concurrent misses on the same key share a single factory call, and every
// caller receives its result. The run belongs to the caller that started it:
// only its factory is called, and only its options set how long the value is
// stored, how long the run can last, whether it completes in the background,
// and which stale fallback is stored when the factory fails. Each caller
// applies its own timeouts and stale-if-error to what it returns.
func (c *Cache[V]) GetOrSet(ctx context.Context, key string, factory Factory[V], opts ...EntryOption) (V, error) {
	cfg := c.resolve(opts)

	fresh, factoryCtx := newRun[V](ctx, cfg)
	v, hit, r, started := c.table.acquire(key, c.clock.Now(), fresh)
	if !started {
		fresh.cancel() // fresh was not used.
	}
	if started {
		c.start(factoryCtx, key, r, factory, cfg)
	}
	if hit {
		// A hit that started a run refreshes the value eagerly: the caller
		// returns the value it found and does not wait.
		return v, nil
	}
	if !started && c.onJoin != nil {
		c.onJoin()
	}
	return c.await(ctx, key, r, cfg)
}

// newRun returns a run that is ready to be registered, and the context its
// factory will receive.
//
// That context keeps the caller's values but not its cancellation, so that a
// caller giving up does not stop the factory: its result is still cached for
// the next caller. Only the run itself cancels it: when its lifetime ends, or
// when its callers stop waiting without background completion.
func newRun[V any](ctx context.Context, cfg entryConfig) (*run[V], context.Context) {
	factoryCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	r := &run[V]{done: make(chan struct{}), cancel: cancel, noBackgroundCompletion: cfg.noBackgroundCompletion}
	return r, factoryCtx
}

// start launches r, which the table has just registered: it calls factory
// with ctx on its own goroutine and, if cfg limits the run's lifetime, starts
// that timer first. It does not wait for the result.
func (c *Cache[V]) start(ctx context.Context, key string, r *run[V], factory Factory[V], cfg entryConfig) {
	// A negative lifetime has already expired: its timer fires at once.
	if cfg.runLifetime != 0 {
		r.lifetime = c.clock.NewTimer(cfg.runLifetime)
		go c.endAtLifetime(key, r)
	}
	go c.execute(ctx, key, r, factory, cfg)
}

// endAtLifetime ends r if its lifetime fires before r finishes: it cancels
// the factory's context, unregisters r so the next caller starts a new run,
// then releases the callers waiting on it with ErrFactoryTimeout. An eager
// refresh ended this way has failed, so it first stores what finish would
// store for that failure: whichever of the two gets there first, the
// outcome is the same.
func (c *Cache[V]) endAtLifetime(key string, r *run[V]) {
	select {
	case <-r.done:
	case <-r.lifetime.C():
		r.cancel()
		if e, ok := r.failedEager(c.clock.Now()); ok {
			c.table.storeWhileRunning(key, r, e)
		}
		c.table.abandon(key, r)
		var zero V
		r.release(zero, ErrFactoryTimeout)
	}
}

// execute calls factory and finishes r however the factory exits. A panic
// would otherwise crash the program from a goroutine the caller does not own,
// and leave every waiter blocked.
func (c *Cache[V]) execute(ctx context.Context, key string, r *run[V], factory Factory[V], cfg entryConfig) {
	var (
		v        V
		err      error
		returned bool
	)
	defer func() {
		r.cancel()
		if p := recover(); p != nil {
			err = fmt.Errorf("shored: factory panicked: %v", p)
		} else if !returned {
			// The factory called runtime.Goexit, for example through t.FailNow.
			err = errors.New("shored: factory exited without returning")
		}
		c.finish(key, r, v, err, cfg)
	}()
	v, err = factory(ctx)
	returned = true
}

// hasFallback reports whether, at time now and under cfg, r's stale value can
// stand in for the factory's result.
func (r *run[V]) hasFallback(now time.Time, cfg entryConfig) bool {
	return cfg.staleIfError && r.hasStale && r.stale.isKept(now)
}

// fallback returns the entry to store and serve in place of the factory's
// result, and reports whether there is one. It is r's stale entry, fresh
// again for the retry-after duration so a failing or slow source is not called
// on every request. Its max age is kept and caps the retry-after window:
// falling back never serves the value past it.
func (r *run[V]) fallback(now time.Time, cfg entryConfig) (entry[V], bool) {
	if !r.hasFallback(now, cfg) {
		return entry[V]{}, false
	}
	e := r.stale
	e.expiresAt = now.Add(cfg.staleRetryAfter)
	if e.expiresAt.After(e.keepUntil) {
		e.expiresAt = e.keepUntil
	}
	return e, true
}

// failedEager returns the entry to store when r fails at time now, if r is an
// eager refresh: the value it refreshed, kept as it was but no longer due, so
// a failing or hanging source is not called again on every hit. It reports
// false when r is not eager or the value has expired: r then fails like any
// other run.
func (r *run[V]) failedEager(now time.Time) (entry[V], bool) {
	if !r.eager || !r.stale.isFresh(now) {
		return entry[V]{}, false
	}
	e := r.stale
	e.eagerAt = time.Time{}
	return e, true
}

// timeout returns how long a caller waits for r under cfg: zero for no limit,
// negative for a timeout that has already expired. A timeout of zero is
// unset. The fallback delay applies only when there is a fallback to return
// instead, and the hard timeout caps it.
func (c *Cache[V]) timeout(r *run[V], cfg entryConfig) time.Duration {
	d := cfg.hardTimeout
	canFallBack := cfg.fallbackAfter != 0 && r.hasFallback(c.clock.Now(), cfg)
	if canFallBack && (d == 0 || cfg.fallbackAfter < d) {
		d = cfg.fallbackAfter
	}
	return d
}

// await returns the result of r, or gives up first if ctx ends or the
// caller's own timeout in cfg elapses. On a timeout the caller gets the
// stale fallback if there is one, and ErrFactoryTimeout otherwise.
func (c *Cache[V]) await(ctx context.Context, key string, r *run[V], cfg entryConfig) (V, error) {
	// A nil channel never delivers, so without a timeout that case of the
	// select can never be chosen. A negative timeout has already expired.
	// The timer is stopped however await returns, so none is left running
	// once the caller has its answer.
	var expired <-chan time.Time
	switch d := c.timeout(r, cfg); {
	case d < 0:
		expired = alreadyExpired
	case d > 0:
		t := c.clock.NewTimer(d)
		defer t.Stop()
		expired = t.C()
	}

	var zero V
	select {
	case <-r.done:
		// Each caller applies its own stale-if-error to a failed run.
		if r.err != nil && r.hasFallback(c.clock.Now(), cfg) {
			return r.stale.value, nil
		}
		return r.value, r.err
	case <-ctx.Done():
		c.leave(key, r)
		return zero, ctx.Err()
	case <-expired:
		c.leave(key, r)
		// Check again now: the max age may have passed while waiting.
		e, ok := r.fallback(c.clock.Now(), cfg)
		if !ok {
			return zero, ErrFactoryTimeout
		}
		c.table.storeWhileRunning(key, r, e)
		return e.value, nil
	}
}

// leave counts the caller out of r and, if that abandoned r, cancels its
// factory. The table decides; the cache acts on it outside the table's lock.
func (c *Cache[V]) leave(key string, r *run[V]) {
	if c.table.leave(key, r) {
		r.cancel()
	}
}

// finish records the result of r, stores what the caller that started r asked
// for (the value on success, the stale fallback on failure), and releases
// every caller waiting on r. cfg is that starting caller's configuration.
// The factory's error is kept, so each caller can apply its own stale-if-error.
func (c *Cache[V]) finish(key string, r *run[V], v V, err error, cfg entryConfig) {
	var e entry[V]
	store := err == nil
	if store {
		e = c.newEntry(v, cfg)
	} else {
		var zero V
		v = zero
		if fe, ok := r.failedEager(c.clock.Now()); ok {
			e, store = fe, true
		} else if fb, ok := r.fallback(c.clock.Now(), cfg); ok {
			e, store = fb, true
		}
	}
	c.table.complete(key, r, e, store)
	if r.lifetime != nil {
		r.lifetime.Stop()
	}
	r.release(v, err)
	if c.onFinish != nil {
		c.onFinish()
	}
}

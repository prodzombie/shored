package shored

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// ErrLoadTimeout is returned by GetOrLoad when the loader takes longer
// than the call's timeout (WithTimeout) or than the load's lifetime
// (WithLoadLifetime).
var ErrLoadTimeout = errors.New("shored: load timed out")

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
	cfg := c.resolve(opts)

	fresh, loaderCtx := newRun[V](ctx, key, cfg)
	v, hit, r, started := c.table.acquire(c.clock.Now(), fresh)
	if started {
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

// start launches r, which the table has just registered: it calls loader
// with ctx on its own goroutine and, if r's lifetime is limited, starts that
// timer first. It does not wait for the result.
func (c *Cache[V]) start(ctx context.Context, r *run[V], loader Loader[V]) {
	// A negative lifetime has already expired: its timer fires at once.
	if r.cfg.loadLifetime != 0 {
		r.lifetime = c.clock.NewTimer(r.cfg.loadLifetime)
		go c.endAtLifetime(r)
	}
	go c.execute(ctx, r, loader)
}

// endAtLifetime ends r if its lifetime fires before r finishes: it cancels
// the loader's context, unregisters r so the next caller starts a new run,
// then releases the callers waiting on it with ErrLoadTimeout. A run ended
// this way has failed, so it first stores what finish would store for that
// failure: whichever of the two gets there first, the outcome is the same.
func (c *Cache[V]) endAtLifetime(r *run[V]) {
	select {
	case <-r.done:
	case <-r.lifetime.C():
		r.cancel()
		if e, ok := r.failureEntry(c.clock.Now()); ok {
			c.table.storeWhileRunning(r, e)
		}
		c.table.abandon(r)
		var zero V
		r.release(zero, ErrLoadTimeout)
	}
}

// execute calls loader and finishes r however the loader exits. A panic
// would otherwise crash the program from a goroutine the caller does not own,
// and leave every waiter blocked.
func (c *Cache[V]) execute(ctx context.Context, r *run[V], loader Loader[V]) {
	var (
		v        V
		err      error
		returned bool
	)
	defer func() {
		r.cancel()
		if p := recover(); p != nil {
			err = fmt.Errorf("shored: loader panicked: %v", p)
		} else if !returned {
			// The loader called runtime.Goexit, for example through t.FailNow.
			err = errors.New("shored: loader exited without returning")
		}
		c.finish(ctx, r, v, err)
	}()
	v, err = loader(ctx)
	returned = true
}

// timeout returns how long a caller waits for r under cfg: zero for no limit,
// negative for a limit that has already expired. A zero timeout or fallback
// delay is unset. The fallback delay applies only when there is a fallback
// to return instead, and the timeout caps it.
func (c *Cache[V]) timeout(r *run[V], cfg callConfig) time.Duration {
	d := cfg.timeout
	canFallBack := cfg.fallbackAfter != 0 && r.hasFallback(c.clock.Now(), cfg)
	if canFallBack && (d == 0 || cfg.fallbackAfter < d) {
		d = cfg.fallbackAfter
	}
	return d
}

// await returns the result of r, or gives up first if ctx ends or the
// caller's own timeout in cfg elapses. On a timeout the caller gets the
// stale fallback if there is one, and ErrLoadTimeout otherwise.
func (c *Cache[V]) await(ctx context.Context, r *run[V], cfg callConfig) (V, error) {
	// A nil channel never delivers, so without a timeout that case of the
	// select can never be chosen. A negative timeout has already expired:
	// its timer fires at once. The timer is stopped however await returns,
	// so none is left running once the caller has its answer.
	var expired <-chan time.Time
	if d := c.timeout(r, cfg); d != 0 {
		t := c.clock.NewTimer(d)
		defer t.Stop()
		expired = t.C()
	}

	var zero V
	select {
	case <-r.done:
		// Each caller applies its own stale-if-error to a failed run.
		if r.err != nil && r.hasFallback(c.clock.Now(), cfg) {
			c.emit.staleIfError(ctx, r.key)
			return r.stale.value, nil
		}
		return r.value, r.err
	case <-ctx.Done():
		c.leave(r)
		return zero, ctx.Err()
	case <-expired:
		c.leave(r)
		c.emit.loadTimeout(ctx, r.key)
		// Check again now: the max age may have passed while waiting.
		e, ok := r.fallback(c.clock.Now(), cfg)
		if !ok {
			return zero, ErrLoadTimeout
		}
		c.table.storeWhileRunning(r, e)
		c.emit.staleIfError(ctx, r.key)
		return e.value, nil
	}
}

// leave counts the caller out of r and, if that abandoned r, cancels its
// loader. The table decides; the cache acts on it outside the table's lock.
func (c *Cache[V]) leave(r *run[V]) {
	if c.table.leave(r) {
		r.cancel()
	}
}

// finish records the result of r, stores what the caller that started r asked
// for (the value on success, the stale fallback on failure), and releases
// every caller waiting on r. What is stored follows r.cfg, that starting
// caller's configuration.
// The loader's error is kept, so each caller can apply its own stale-if-error.
// Events are reported with ctx, the loader's context, once the callers are
// released, so a sync handler does not delay them.
func (c *Cache[V]) finish(ctx context.Context, r *run[V], v V, err error) {
	var e entry[V]
	store := err == nil
	if store {
		e = c.newEntry(v, r.cfg)
	} else {
		var zero V
		v = zero
		e, store = r.failureEntry(c.clock.Now())
	}
	stored, background := c.table.complete(r, e, store)
	if r.lifetime != nil {
		r.lifetime.Stop()
	}
	r.release(v, err)
	if err == nil {
		c.emit.loadSuccess(ctx, r.key, background)
		// A newer write discards the loaded value: it was not set.
		if stored {
			c.emit.set(ctx, r.key)
		}
	} else {
		c.emit.loadError(ctx, r.key, err, background)
	}
	if c.onFinish != nil {
		c.onFinish()
	}
}

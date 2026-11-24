package shored

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// ErrFactoryTimeout is returned by GetOrSet when the factory takes longer
// than the call's hard timeout.
var ErrFactoryTimeout = errors.New("shored: factory timed out")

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
	// the fallback used by fail-safe when the factory fails.
	stale    entry[V]
	hasStale bool
}

// GetOrSet returns the value stored under key or, on a miss, the value produced by factory.
// The options apply to the value when it is stored.
//
// Concurrent misses on the same key share a single factory call: only the
// first caller's factory and options are used, and every caller receives its result.
func (c *Cache[V]) GetOrSet(ctx context.Context, key string, factory Factory[V], opts ...EntryOption) (V, error) {
	cfg := c.resolve(opts)
	now := c.clock.Now()

	// Checking for a value and joining or starting a run must be one step:
	// a run that finished in between would otherwise go unnoticed and the
	// factory would be called a second time.
	c.mu.Lock()
	e, found := c.entries[key]
	if found && e.isFresh(now) {
		c.mu.Unlock()
		return e.value, nil
	}
	if r, ok := c.runs[key]; ok {
		c.mu.Unlock()
		if c.onJoin != nil {
			c.onJoin()
		}
		return c.await(ctx, key, r, cfg)
	}
	r := &run[V]{done: make(chan struct{}), stale: e, hasStale: found}
	c.runs[key] = r
	c.mu.Unlock()

	// The factory runs on its own goroutine, with a context that keeps the
	// caller's values but not its cancellation, so that a caller giving up
	// does not stop it: its result is still cached for the next caller.
	factoryCtx := context.WithoutCancel(ctx)
	go c.execute(factoryCtx, key, r, factory, cfg)
	return c.await(ctx, key, r, cfg)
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
	return cfg.failSafe && r.hasStale && r.stale.isKept(now)
}

// fallback returns the entry to store and serve in place of the factory's
// result, and reports whether there is one. It is r's stale entry, fresh
// again for the throttle duration so a failing or slow source is not called
// on every request. Its max duration is kept and caps the throttle window:
// falling back never serves the value past it.
func (r *run[V]) fallback(now time.Time, cfg entryConfig) (entry[V], bool) {
	if !r.hasFallback(now, cfg) {
		return entry[V]{}, false
	}
	e := r.stale
	e.expiresAt = now.Add(cfg.failSafeThrottleDuration)
	if e.expiresAt.After(e.keepUntil) {
		e.expiresAt = e.keepUntil
	}
	return e, true
}

// timeout returns how long a caller waits for r under cfg, or zero for no
// limit. The soft timeout applies only when there is a fallback to return
// instead, and the hard timeout caps it.
func (c *Cache[V]) timeout(r *run[V], cfg entryConfig) time.Duration {
	d := cfg.hardTimeout
	soft := cfg.softTimeout > 0 && r.hasFallback(c.clock.Now(), cfg)
	if soft && (d <= 0 || cfg.softTimeout < d) {
		d = cfg.softTimeout
	}
	return d
}

// await returns the result of r, or gives up first if ctx ends or the
// caller's own timeout in cfg elapses. On a timeout the caller gets the
// fail-safe fallback if there is one, and ErrFactoryTimeout otherwise.
func (c *Cache[V]) await(ctx context.Context, key string, r *run[V], cfg entryConfig) (V, error) {
	// A nil channel never delivers, so without a timeout that case of the
	// select can never be chosen. The timer is stopped however await
	// returns, so none is left running once the caller has its answer.
	var expired <-chan time.Time
	if d := c.timeout(r, cfg); d > 0 {
		t := c.clock.NewTimer(d)
		defer t.Stop()
		expired = t.C()
	}

	var zero V
	select {
	case <-r.done:
		return r.value, r.err
	case <-ctx.Done():
		return zero, ctx.Err()
	case <-expired:
		// Check again now: the max duration may have passed while waiting.
		e, ok := r.fallback(c.clock.Now(), cfg)
		if !ok {
			return zero, ErrFactoryTimeout
		}
		// Store the fallback only while r is still running: if the factory
		// finished in the meantime, its fresh value must not be overwritten.
		c.mu.Lock()
		if c.runs[key] == r {
			c.entries[key] = e
		}
		c.mu.Unlock()
		return e.value, nil
	}
}

// finish records the result of r, stores the value on success, and releases
// every caller waiting on r. cfg is the configuration of the caller that
// started r.
func (c *Cache[V]) finish(key string, r *run[V], v V, err error, cfg entryConfig) {
	var e entry[V]
	store := err == nil
	if store {
		e = c.newEntry(v, cfg)
	} else {
		var zero V
		v = zero
		if fb, ok := r.fallback(c.clock.Now(), cfg); ok {
			v, err = fb.value, nil
			e, store = fb, true
		}
	}
	r.value, r.err = v, err

	// Storing the value and removing the run must be one step: a caller
	// arriving in between would find neither and call the factory again.
	c.mu.Lock()
	if store {
		c.entries[key] = e
	}
	delete(c.runs, key)
	c.mu.Unlock()

	close(r.done)
}

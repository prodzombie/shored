package shored

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"
)

// start launches r, which the table has just registered: it calls loader
// with ctx on its own goroutine and, if r's lifetime is limited, starts that
// timer first. It does not wait for the result.
func (c *Cache[V]) start(ctx context.Context, r *run[V], loader Loader[V]) {
	c.life.Hold()
	if r.cfg.loadLifetime == 0 {
		go func() {
			defer c.life.LeaveCall()
			c.execute(ctx, r, loader, func(result loadResult[V]) { c.finish(ctx, r, result, nil) })
		}()
		return
	}

	// A negative lifetime has already expired: its timer fires at once.
	lifetime := c.clock.NewTimer(r.cfg.loadLifetime)
	c.life.Hold()
	completed := c.startLoader(ctx, r, loader)
	go func() { defer c.life.LeaveCall(); c.coordinate(ctx, r, completed, lifetime) }()
}

// startLoader launches the loader and returns the channel that offers its
// result to the coordinator.
func (c *Cache[V]) startLoader(ctx context.Context, r *run[V], loader Loader[V]) <-chan loadResult[V] {
	completed := make(chan loadResult[V])
	go func() {
		defer c.life.LeaveCall()
		c.execute(ctx, r, loader, func(result loadResult[V]) {
			select {
			case completed <- result:
			case <-r.done:
				// Expiration already settled the run. The loader still reports
				// its own outcome when it eventually returns.
				c.life.UnregisterLoader(r)
				c.reportCompletion(ctx, r, result, false, c.table.isBackground(r))
			}
		})
	}()
	return completed
}

// coordinate selects the outcome that determines both the cache update and
// what the waiters receive. When both cases are ready, either can win.
func (c *Cache[V]) coordinate(ctx context.Context, r *run[V], completed <-chan loadResult[V], lifetime Timer) {
	select {
	case result := <-completed:
		c.finish(ctx, r, result, lifetime)
	case <-lifetime.C():
		r.cancel()
		now := c.clock.Now()
		e, store := r.failureEntry(now)
		c.table.complete(now, r, e, store)
		r.release(loadResult[V]{err: ErrLoadTimeout})
		c.emit.notify(c.emit.events.LoadLifetimeExpired, ctx, r.key)
	}
}

// execute hands off the loader result however the loader exits. A panic
// would otherwise crash the program from a goroutine the caller does not own,
// and leave every waiter blocked.
func (c *Cache[V]) execute(ctx context.Context, r *run[V], loader Loader[V], complete func(loadResult[V])) {
	var result loadResult[V]
	returned := false
	defer func() {
		if p := recover(); p != nil {
			result.err = fmt.Errorf("shored: loader panicked: %v", p)
		} else if !returned {
			// The loader called runtime.Goexit, for example through t.FailNow.
			result.err = errors.New("shored: loader exited without returning")
		}
		complete(result)
	}()
	// A refresh needs the version before calling the source, even
	// though it already has a fresh value and ignores a shared hit.
	_, versioned := c.l2.(VersionedL2Store)
	var version string
	if c.l2 != nil && (!r.eager || versioned) {
		e, ok, err := c.readL2(ctx, r.key, &version, r.pending)
		result.readErr = err
		if ctx.Err() != nil {
			result.err = ctx.Err()
			returned = true
			return
		}
		// Decoding or waiting for a peer refresh can cross the deadline.
		if ok && !r.eager && e.isFresh(c.clock.Now()) {
			result.value, result.prepared = e.value, &e
			returned = true
			return
		}
	}
	result.loaded = true
	if r.cfg.refreshBeta > 0 {
		start := c.clock.Now()
		result.value, result.err = loader(ctx)
		result.duration = c.clock.Now().Sub(start)
	} else {
		result.value, result.err = loader(ctx)
	}
	// Keep store I/O on the loader goroutine so the coordinator can
	// still expire the run. Never send an unguarded write after a
	// versioned lookup failed.
	if result.err == nil && c.l2 != nil && (!versioned || version != "" && result.readErr == nil) {
		if w := c.table.reserveWrite(r); w.Pending() {
			e := c.loadedEntry(c.clock.Now(), result, r.cfg)
			result.prepared = &e
			var accepted bool
			accepted, result.writeErr = c.writeL2(ctx, r.key, w, &e, version)
			result.conflict = !accepted && result.writeErr == nil
		}
	}
	returned = true
}

func (c *Cache[V]) loadedEntry(now time.Time, result loadResult[V], cfg callConfig) entry[V] {
	e := c.newEntry(now, result.value, cfg)
	if scale := float64(result.duration) * cfg.refreshBeta; scale > 0 && !math.IsInf(scale, 1) {
		e.refreshScale = scale
	}
	return e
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
		if r.result.err != nil && r.hasFallback(c.clock.Now(), cfg) {
			c.emit.staleIfError(ctx, r.key)
			return r.stale.value, nil
		}
		return r.result.value, r.result.err
	case <-ctx.Done():
		c.leave(r)
		return zero, ctx.Err()
	case <-expired:
		c.leave(r)
		c.emit.loadTimeout(ctx, r.key)
		// Check again now: the max age may have passed while waiting.
		now := c.clock.Now()
		e, ok := r.fallback(now, cfg)
		if !ok {
			return zero, ErrLoadTimeout
		}
		c.table.storeWhileRunning(now, r, e)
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
func (c *Cache[V]) finish(ctx context.Context, r *run[V], result loadResult[V], lifetime Timer) {
	var e entry[V]
	now := c.clock.Now()
	store := result.err == nil
	if result.prepared != nil {
		e = *result.prepared
		store = store && !result.conflict && (result.loaded || e.isFresh(now))
	} else if store {
		e = c.loadedEntry(now, result, r.cfg)
	} else {
		var zero V
		result.value = zero
		e, store = r.failureEntry(now)
	}
	stored, background := c.table.complete(now, r, e, store)
	if lifetime != nil {
		lifetime.Stop()
	}
	r.cancel()
	c.life.UnregisterLoader(r)
	r.release(result)
	c.reportCompletion(ctx, r, result, stored, background)
}

// reportCompletion runs after callers are released so sync handlers cannot
// delay them. It reports what the loader did, even after an expiration.
func (c *Cache[V]) reportCompletion(ctx context.Context, r *run[V], result loadResult[V], stored, background bool) {
	c.emit.l2Error(ctx, r.key, "get", result.readErr)
	c.emit.l2Error(ctx, r.key, "set", result.writeErr)
	if result.loaded && result.err != nil {
		c.emit.loadError(ctx, r.key, result.err, background)
	} else if result.loaded {
		c.emit.loadSuccess(ctx, r.key, background)
		// A superseded or rejected result was not set.
		if stored {
			c.emit.set(ctx, r.key)
		}
	}
	if c.onFinish != nil {
		c.onFinish()
	}
}

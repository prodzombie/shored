package shored

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// ErrLoadTimeout is returned by GetOrLoad when the loader takes longer
// than the call's timeout (WithTimeout) or than the load's lifetime
// (WithLoadLifetime).
var ErrLoadTimeout = errors.New("shored: load timed out")

// Loader produces the value for a key that is missing from the cache.
type Loader[V any] func(ctx context.Context) (V, error)

// result is what a run gives the callers waiting for it. It is written once:
// value and err are written before done is closed and only read after, so
// they need no lock.
type result[V any] struct {
	done  chan struct{}
	value V
	err   error

	// released guards closing done: both the loader finishing and the run's
	// lifetime ending try to release the result, and only the first one
	// counts.
	released sync.Once
}

// release records the value and error every waiting caller receives, and
// wakes them. Only the first call has an effect.
func (r *result[V]) release(v V, err error) {
	r.released.Do(func() {
		r.value, r.err = v, err
		close(r.done)
	})
}

// run is one loader call in progress for a key. Callers that miss on the
// same key while it runs wait for its result instead of calling their own
// loader.
type run[V any] struct {
	// result is embedded: r.done, r.value, r.err and r.release are its own.
	result[V]

	// stale is the expired entry found when the run started, if any. It is
	// the fallback used by stale-if-error when the loader fails.
	stale    entry[V]
	hasStale bool

	// reg belongs to the table, and is only touched under its lock: outside
	// table.go nothing reads or writes r.reg.
	reg registration

	// lifetime, if set, ends r when it fires. It is created before the
	// loader starts and stopped by finish before r is released, so no
	// caller sees it still pending once it has its answer.
	lifetime Timer

	// cancel cancels the loader's context. It is set before r is registered,
	// so every caller sees it.
	cancel context.CancelFunc

	// cfg is the configuration of the caller that started r: the run belongs
	// to that caller, so cfg decides what r stores, how long it can last and
	// whether the last caller to stop waiting cancels it. Like stale and
	// eager, it is not changed once r is registered, so it is read without
	// the table's lock.
	cfg callConfig

	// eager is set, before r is registered, when a hit started r to refresh
	// stale, a value that was still fresh.
	eager bool
}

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

	fresh, loaderCtx := newRun[V](ctx, cfg)
	v, hit, r, started := c.table.acquire(key, c.clock.Now(), fresh)
	if started {
		c.start(loaderCtx, key, r, loader)
	} else {
		fresh.cancel() // fresh was not used.
	}
	if hit {
		// A hit that started a run refreshes the value eagerly: the caller
		// returns the value it found and does not wait.
		c.emit.notify(c.emit.events.Hit, ctx, key)
		if started {
			c.emit.notify(c.emit.events.Refresh, ctx, key)
		}
		return v, nil
	}
	// Joining a run is a miss too: there was no value for this caller.
	c.emit.notify(c.emit.events.Miss, ctx, key)
	if !started && c.onJoin != nil {
		c.onJoin()
	}
	return c.await(ctx, key, r, cfg)
}

// newRun returns a run that is ready to be registered, and the context its
// loader will receive.
//
// That context keeps the caller's values but not its cancellation, so that a
// caller giving up does not stop the loader: its result is still cached for
// the next caller. Only the run itself cancels it: when its lifetime ends, or
// when its callers all stop waiting under WithCancelWhenAbandoned.
func newRun[V any](ctx context.Context, cfg callConfig) (*run[V], context.Context) {
	loaderCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	r := &run[V]{result: result[V]{done: make(chan struct{})}, cancel: cancel, cfg: cfg}
	return r, loaderCtx
}

// asLoadOver sets r up, before it is registered, as the load a miss starts.
// e is the expired entry found for the key, if found is true: r can fall
// back on it.
func (r *run[V]) asLoadOver(e entry[V], found bool) {
	r.stale, r.hasStale = e, found
}

// asRefreshOf sets r up, before it is registered, as the eager refresh a hit
// starts for e, a value that is still fresh.
func (r *run[V]) asRefreshOf(e entry[V]) {
	r.stale, r.hasStale = e, true
	r.eager = true
	// Nobody waits for an eager refresh, so it always completes in the
	// background, even if callers that join it later leave.
	r.cfg.cancelWhenAbandoned = false
}

// start launches r, which the table has just registered: it calls loader
// with ctx on its own goroutine and, if r's lifetime is limited, starts that
// timer first. It does not wait for the result.
func (c *Cache[V]) start(ctx context.Context, key string, r *run[V], loader Loader[V]) {
	// A negative lifetime has already expired: its timer fires at once.
	if r.cfg.loadLifetime != 0 {
		r.lifetime = c.clock.NewTimer(r.cfg.loadLifetime)
		go c.endAtLifetime(key, r)
	}
	go c.execute(ctx, key, r, loader)
}

// endAtLifetime ends r if its lifetime fires before r finishes: it cancels
// the loader's context, unregisters r so the next caller starts a new run,
// then releases the callers waiting on it with ErrLoadTimeout. A run ended
// this way has failed, so it first stores what finish would store for that
// failure: whichever of the two gets there first, the outcome is the same.
func (c *Cache[V]) endAtLifetime(key string, r *run[V]) {
	select {
	case <-r.done:
	case <-r.lifetime.C():
		r.cancel()
		if e, ok := r.failureEntry(c.clock.Now()); ok {
			c.table.storeWhileRunning(key, r, e)
		}
		c.table.abandon(key, r)
		var zero V
		r.release(zero, ErrLoadTimeout)
	}
}

// execute calls loader and finishes r however the loader exits. A panic
// would otherwise crash the program from a goroutine the caller does not own,
// and leave every waiter blocked.
func (c *Cache[V]) execute(ctx context.Context, key string, r *run[V], loader Loader[V]) {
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
		c.finish(ctx, key, r, v, err)
	}()
	v, err = loader(ctx)
	returned = true
}

// hasFallback reports whether, at time now and under cfg, r's stale value can
// stand in for the loader's result.
func (r *run[V]) hasFallback(now time.Time, cfg callConfig) bool {
	return cfg.staleIfError && r.hasStale && r.stale.isKept(now)
}

// fallback returns the entry to store and serve in place of the loader's
// result, and reports whether there is one. It is r's stale entry, fresh
// again for the retry-after duration so a failing or slow source is not called
// on every request. Its max age is kept and caps the retry-after window:
// falling back never serves the value past it.
func (r *run[V]) fallback(now time.Time, cfg callConfig) (entry[V], bool) {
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

// failureEntry returns the entry to store when r fails at time now, and
// reports whether there is one. An eager refresh keeps the value it was
// refreshing; any other run stores the stale fallback its starting caller
// asked for. Every way a run can fail goes through here, so they all store
// the same thing.
func (r *run[V]) failureEntry(now time.Time) (entry[V], bool) {
	if e, ok := r.failedEager(now); ok {
		return e, true
	}
	return r.fallback(now, r.cfg)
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
func (c *Cache[V]) await(ctx context.Context, key string, r *run[V], cfg callConfig) (V, error) {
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
			c.emit.notify(c.emit.events.StaleIfError, ctx, key)
			return r.stale.value, nil
		}
		return r.value, r.err
	case <-ctx.Done():
		c.leave(key, r)
		return zero, ctx.Err()
	case <-expired:
		c.leave(key, r)
		c.emit.notify(c.emit.events.LoadTimeout, ctx, key)
		// Check again now: the max age may have passed while waiting.
		e, ok := r.fallback(c.clock.Now(), cfg)
		if !ok {
			return zero, ErrLoadTimeout
		}
		c.table.storeWhileRunning(key, r, e)
		c.emit.notify(c.emit.events.StaleIfError, ctx, key)
		return e.value, nil
	}
}

// leave counts the caller out of r and, if that abandoned r, cancels its
// loader. The table decides; the cache acts on it outside the table's lock.
func (c *Cache[V]) leave(key string, r *run[V]) {
	if c.table.leave(key, r) {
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
func (c *Cache[V]) finish(ctx context.Context, key string, r *run[V], v V, err error) {
	var e entry[V]
	store := err == nil
	if store {
		e = c.newEntry(v, r.cfg)
	} else {
		var zero V
		v = zero
		e, store = r.failureEntry(c.clock.Now())
	}
	stored, background := c.table.complete(key, r, e, store)
	if r.lifetime != nil {
		r.lifetime.Stop()
	}
	r.release(v, err)
	if err == nil {
		success := c.emit.events.LoadSuccess
		if background {
			success = c.emit.events.BackgroundLoadSuccess
		}
		c.emit.notify(success, ctx, key)
		// A newer write discards the loaded value: it was not set.
		if stored {
			c.emit.notify(c.emit.events.Set, ctx, key)
		}
	} else {
		failure := c.emit.events.LoadError
		if background {
			failure = c.emit.events.BackgroundLoadError
		}
		c.emit.notifyError(failure, ctx, key, err)
	}
	if c.onFinish != nil {
		c.onFinish()
	}
}

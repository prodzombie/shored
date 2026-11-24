// Package shored is a typed in-memory cache.
package shored

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// defaultDuration is how long a value stays in the cache when no duration is given.
const defaultDuration = 30 * time.Second

// Clock tells the cache the current time and measures durations with timers.
type Clock interface {
	Now() time.Time
	NewTimer(d time.Duration) Timer
}

// Timer delivers the time on its channel once its duration has elapsed,
// unless it is stopped first.
type Timer interface {
	C() <-chan time.Time
	Stop()
}

type realClock struct{}

func (realClock) Now() time.Time { return time.Now() }

func (realClock) NewTimer(d time.Duration) Timer { return realTimer{time.NewTimer(d)} }

// realTimer adapts time.Timer, whose channel is a field, to the Timer interface.
type realTimer struct{ t *time.Timer }

func (r realTimer) C() <-chan time.Time { return r.t.C }
func (r realTimer) Stop()               { r.t.Stop() }

// Option configures a Cache.
type Option func(*config)

type config struct {
	clock           Clock
	defaultDuration time.Duration
}

// WithClock makes the cache read the time from clock instead of the system clock.
func WithClock(clock Clock) Option {
	return func(cfg *config) { cfg.clock = clock }
}

// WithDefaultDuration sets how long values stay in the cache when Set is given no duration.
func WithDefaultDuration(d time.Duration) Option {
	return func(cfg *config) { cfg.defaultDuration = d }
}

// EntryOption configures a single call that stores a value.
type EntryOption func(*entryConfig)

type entryConfig struct {
	duration                 time.Duration
	failSafe                 bool
	failSafeMaxDuration      time.Duration
	failSafeThrottleDuration time.Duration
	softTimeout              time.Duration
	hardTimeout              time.Duration
}

// WithDuration sets how long the value stays in the cache.
func WithDuration(d time.Duration) EntryOption {
	return func(cfg *entryConfig) { cfg.duration = d }
}

// ErrFactoryTimeout is returned by GetOrSet when the factory takes longer
// than the call's hard timeout.
var ErrFactoryTimeout = errors.New("shored: factory timed out")

// WithSoftTimeout makes GetOrSet stop waiting for the factory after d and
// return the fail-safe fallback instead.
func WithSoftTimeout(d time.Duration) EntryOption {
	return func(cfg *entryConfig) { cfg.softTimeout = d }
}

// WithHardTimeout makes GetOrSet stop waiting for the factory after d and
// return ErrFactoryTimeout.
func WithHardTimeout(d time.Duration) EntryOption {
	return func(cfg *entryConfig) { cfg.hardTimeout = d }
}

// WithFailSafe lets GetOrSet fall back to an expired value when the factory fails.
//
// It must be given both when the value is stored and when GetOrSet is called.
// maxDuration is how long after being stored a value can still serve as a
// fallback. throttleDuration is how long a fallback value is then returned
// without calling the factory again.
func WithFailSafe(maxDuration, throttleDuration time.Duration) EntryOption {
	return func(cfg *entryConfig) {
		cfg.failSafe = true
		cfg.failSafeMaxDuration = maxDuration
		cfg.failSafeThrottleDuration = throttleDuration
	}
}

type entry[V any] struct {
	value V

	// expiresAt is the logical expiry: until then the value is fresh.
	expiresAt time.Time

	// keepUntil is the physical limit: until then an expired value can still
	// serve as a fail-safe fallback. Without fail-safe it is the zero time,
	// so the value is never a fallback.
	keepUntil time.Time
}

// Cache stores values of type V under string keys.
// It is safe for concurrent use by multiple goroutines.
type Cache[V any] struct {
	clock           Clock
	defaultDuration time.Duration

	mu      sync.RWMutex
	entries map[string]entry[V]
	runs    map[string]*run[V]

	// onJoin, if set, is called when a GetOrSet call attaches to a factory
	// run that is already in progress. Only tests set it.
	onJoin func()
}

// New returns an empty cache.
func New[V any](opts ...Option) *Cache[V] {
	cfg := config{clock: realClock{}, defaultDuration: defaultDuration}
	for _, opt := range opts {
		opt(&cfg)
	}
	return &Cache[V]{
		clock:           cfg.clock,
		defaultDuration: cfg.defaultDuration,
		entries:         make(map[string]entry[V]),
		runs:            make(map[string]*run[V]),
	}
}

// resolve applies opts on top of the cache's defaults.
func (c *Cache[V]) resolve(opts []EntryOption) entryConfig {
	cfg := entryConfig{duration: c.defaultDuration}
	for _, opt := range opts {
		opt(&cfg)
	}
	return cfg
}

// newEntry builds the entry for value, applying opts on top of the cache's defaults.
func (c *Cache[V]) newEntry(value V, opts []EntryOption) entry[V] {
	cfg := c.resolve(opts)
	now := c.clock.Now()
	e := entry[V]{
		value:     value,
		expiresAt: now.Add(cfg.duration),
	}
	if cfg.failSafe {
		e.keepUntil = now.Add(cfg.failSafeMaxDuration)
	}
	return e
}

// isFresh reports whether e can still be returned at time now.
// A value is fresh until the instant its duration ends, inclusive.
func (e entry[V]) isFresh(now time.Time) bool {
	return !e.expiresAt.Before(now)
}

// isKept reports whether e can still serve as a fail-safe fallback at time now.
func (e entry[V]) isKept(now time.Time) bool {
	return !e.keepUntil.Before(now)
}

// Set stores value under key, replacing any previous value.
func (c *Cache[V]) Set(ctx context.Context, key string, value V, opts ...EntryOption) error {
	e := c.newEntry(value, opts)

	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries[key] = e
	return nil
}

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
		return c.await(ctx, key, r, c.resolve(opts))
	}
	r := &run[V]{done: make(chan struct{}), stale: e, hasStale: found}
	c.runs[key] = r
	c.mu.Unlock()

	// The factory runs on its own goroutine, with a context that keeps the
	// caller's values but not its cancellation, so that a caller giving up
	// does not stop it: its result is still cached for the next caller.
	factoryCtx := context.WithoutCancel(ctx)
	go c.execute(factoryCtx, key, r, factory, opts)
	return c.await(ctx, key, r, c.resolve(opts))
}

// execute calls factory and finishes r however the factory exits. A panic
// would otherwise crash the program from a goroutine the caller does not own,
// and leave every waiter blocked.
func (c *Cache[V]) execute(ctx context.Context, key string, r *run[V], factory Factory[V], opts []EntryOption) {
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
		c.finish(key, r, v, err, opts)
	}()
	v, err = factory(ctx)
	returned = true
}

// hasFallback reports whether, at time now and under cfg, r's stale value can
// stand in for the factory's result.
func (r *run[V]) hasFallback(now time.Time, cfg entryConfig) bool {
	return cfg.failSafe && r.hasStale && r.stale.isKept(now)
}

// throttled returns r's stale entry treated as fresh for the throttle
// duration, so a failing or slow source is not called on every request.
// Its max duration is kept and caps the throttle window: falling back never
// serves the value past it.
func (r *run[V]) throttled(now time.Time, cfg entryConfig) entry[V] {
	e := r.stale
	e.expiresAt = now.Add(cfg.failSafeThrottleDuration)
	if e.expiresAt.After(e.keepUntil) {
		e.expiresAt = e.keepUntil
	}
	return e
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
		now := c.clock.Now()
		if !r.hasFallback(now, cfg) {
			return zero, ErrFactoryTimeout
		}
		// Store the fallback only while r is still running: if the factory
		// finished in the meantime, its fresh value must not be overwritten.
		e := r.throttled(now, cfg)
		c.mu.Lock()
		if c.runs[key] == r {
			c.entries[key] = e
		}
		c.mu.Unlock()
		return r.stale.value, nil
	}
}

// finish records the result of r, stores the value on success, and releases
// every caller waiting on r.
func (c *Cache[V]) finish(key string, r *run[V], v V, err error, opts []EntryOption) {
	var e entry[V]
	store := err == nil
	if store {
		e = c.newEntry(v, opts)
	} else {
		var zero V
		v = zero
		now := c.clock.Now()
		if cfg := c.resolve(opts); r.hasFallback(now, cfg) {
			v, err = r.stale.value, nil
			e = r.throttled(now, cfg)
			store = true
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

// Delete removes the value stored under key. Deleting a missing key does nothing.
func (c *Cache[V]) Delete(ctx context.Context, key string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.entries, key)
	return nil
}

// Expire makes the value stored under key a miss, while keeping it available
// as a fail-safe fallback until its max duration ends.
func (c *Cache[V]) Expire(ctx context.Context, key string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.entries[key]; ok {
		// The zero time is before any real time, so the value is stale
		// from now on, even at the instant Expire is called.
		e.expiresAt = time.Time{}
		c.entries[key] = e
	}
	return nil
}

// Get returns the value stored under key and reports whether it was found.
// A value is found until the instant its duration ends, inclusive.
func (c *Cache[V]) Get(ctx context.Context, key string) (V, bool, error) {
	c.mu.RLock()
	e, ok := c.entries[key]
	c.mu.RUnlock()

	if !ok || !e.isFresh(c.clock.Now()) {
		var zero V
		return zero, false, nil
	}
	return e.value, true, nil
}

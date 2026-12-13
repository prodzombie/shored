package shored

import "time"

// Option configures a Cache.
type Option func(*config)

type config struct {
	l2                    L2Store
	backplaneRefreshLimit int
	capacity              int
	clock                 Clock
	defaultTTL            time.Duration
	defaultTTLJitter      float64
	defaultLoadLifetime   time.Duration

	// emit reports events to the handlers given to WithEvents.
	emit emitter

	// rand returns a random number in [0, 1). Tests replace it.
	rand func() float64

	// onJoin, if set, is called when a GetOrLoad call attaches to a loader
	// run that is already in progress. Only tests set it.
	onJoin func()

	// onFinish, if set, is called when a loader run has finished, after its
	// result was stored or discarded. Only tests set it.
	onFinish func()
}

// WithCapacity limits the number of local entries, including stale values.
// A full cache reclaims expired entries first, then considers the least
// recently used entry. Set always stores its value. A new loader result
// displaces a fresh entry only if TinyLFU estimates
// more requests for the new key. Callers still receive the result either way.
// The default and non-positive limits leave the cache unbounded.
func WithCapacity(entries int) Option {
	return func(cfg *config) { cfg.capacity = entries }
}

// WithClock makes the cache read the time from clock instead of the system clock.
func WithClock(clock Clock) Option {
	return func(cfg *config) { cfg.clock = clock }
}

// WithDefaultTTL sets how long values stay in the cache when Set or GetOrLoad
// is given no TTL.
func WithDefaultTTL(d time.Duration) Option {
	return func(cfg *config) { cfg.defaultTTL = d }
}

// WithDefaultTTLJitter applies WithTTLJitter to Set and GetOrLoad by default.
// A per-call WithTTLJitter replaces it, including zero to disable jitter.
func WithDefaultTTLJitter(fraction float64) Option {
	return func(cfg *config) { cfg.defaultTTLJitter = fraction }
}

// WithDefaultLoadLifetime sets how long a loader run can keep its key busy
// when GetOrLoad is given no load lifetime. It is one minute unless set.
// Zero means no limit; a negative d has already expired.
func WithDefaultLoadLifetime(d time.Duration) Option {
	return func(cfg *config) { cfg.defaultLoadLifetime = d }
}

// CallOption configures a single call to Set or GetOrLoad.
type CallOption func(*callConfig)

type callConfig struct {
	ttl                 time.Duration
	staleIfError        bool
	staleMaxAge         time.Duration
	staleRetryAfter     time.Duration
	fallbackAfter       time.Duration
	timeout             time.Duration
	loadLifetime        time.Duration
	cancelWhenAbandoned bool
	refreshAfter        float64
	refreshBeta         float64
	ttlJitter           float64
}

// WithTTL sets how long the value stays in the cache.
func WithTTL(d time.Duration) CallOption {
	return func(cfg *callConfig) { cfg.ttl = d }
}

// WithTTLJitter shortens the TTL by a random part of fraction of it, so that
// values stored together do not all expire together. The TTL is never
// lengthened: a value is never fresh past it. A fraction outside (0, 1) means
// no jitter.
func WithTTLJitter(fraction float64) CallOption {
	return func(cfg *callConfig) { cfg.ttlJitter = fraction }
}

// WithFallbackAfter makes GetOrLoad stop waiting for the loader after d and
// return the stale fallback instead. It applies only when there is a
// fallback. Zero means no fallback delay; a negative d has already expired.
func WithFallbackAfter(d time.Duration) CallOption {
	return func(cfg *callConfig) { cfg.fallbackAfter = d }
}

// WithTimeout makes GetOrLoad stop waiting for the loader after d and
// return the stale fallback if there is one, or ErrLoadTimeout.
// Zero means no timeout; a negative d has already expired.
func WithTimeout(d time.Duration) CallOption {
	return func(cfg *callConfig) { cfg.timeout = d }
}

// WithLoadLifetime limits how long the loader run started by this call can
// keep its key busy. When d elapses, the loader's context is cancelled, the
// next caller starts a new run, and callers still waiting are released with
// ErrLoadTimeout, or their stale fallback. It overrides the cache's
// default. Zero means no limit; a negative d has already expired.
func WithLoadLifetime(d time.Duration) CallOption {
	return func(cfg *callConfig) { cfg.loadLifetime = d }
}

// WithCancelWhenAbandoned cancels the loader's context once no caller is
// waiting for the run started by this call, instead of letting the loader
// finish in the background and cache its result.
func WithCancelWhenAbandoned() CallOption {
	return func(cfg *callConfig) { cfg.cancelWhenAbandoned = true }
}

// WithRefreshAfter makes the stored value due for refresh once threshold, a
// fraction of its TTL, has elapsed. A GetOrLoad hit on a due value
// returns it at once and refreshes it in the background with its own loader.
// A threshold outside (0, 1) means no eager refresh.
func WithRefreshAfter(threshold float64) CallOption {
	return func(cfg *callConfig) { cfg.refreshAfter = threshold }
}

// WithProbabilisticRefresh enables XFetch for a successful GetOrLoad.
// On each fresh GetOrLoad hit the chance of a background refresh is
// exp(-remainingTTL / (beta * previousLoadTime)). A larger beta starts
// refreshes earlier. Set and instantaneous loads have no measured cost.
// A non-positive or non-finite product disables probabilistic refresh.
// A fixed WithRefreshAfter threshold can also trigger the same refresh.
func WithProbabilisticRefresh(beta float64) CallOption {
	return func(cfg *callConfig) { cfg.refreshBeta = beta }
}

// WithStaleIfError lets GetOrLoad fall back to an expired value when the loader fails.
//
// It must be given both when the value is stored and when GetOrLoad is called.
// maxAge is how long after being stored a value can still serve as a
// fallback. retryAfter is how long a fallback value is then returned
// without calling the loader again.
func WithStaleIfError(maxAge, retryAfter time.Duration) CallOption {
	return func(cfg *callConfig) {
		cfg.staleIfError = true
		cfg.staleMaxAge = maxAge
		cfg.staleRetryAfter = retryAfter
	}
}

// resolve applies opts on top of the cache's defaults.
func (c *Cache[V]) resolve(opts []CallOption) callConfig {
	defaults := callConfig{ttl: c.defaultTTL, ttlJitter: c.defaultTTLJitter, loadLifetime: c.defaultLoadLifetime}
	// Applying options moves cfg to the heap, since its address is passed to
	// them: without options, the defaults are returned as they are.
	if len(opts) == 0 {
		return defaults
	}
	cfg := defaults
	for _, opt := range opts {
		opt(&cfg)
	}
	return cfg
}

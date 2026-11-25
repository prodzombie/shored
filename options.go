package shored

import "time"

// Option configures a Cache.
type Option func(*config)

type config struct {
	clock              Clock
	defaultTTL         time.Duration
	defaultRunLifetime time.Duration
}

// WithClock makes the cache read the time from clock instead of the system clock.
func WithClock(clock Clock) Option {
	return func(cfg *config) { cfg.clock = clock }
}

// WithDefaultTTL sets how long values stay in the cache when Set is given no TTL.
func WithDefaultTTL(d time.Duration) Option {
	return func(cfg *config) { cfg.defaultTTL = d }
}

// WithDefaultRunLifetime sets how long a factory run can keep its key busy
// when GetOrSet is given no run lifetime. It is one minute unless set.
// Zero means no limit; a negative d has already expired.
func WithDefaultRunLifetime(d time.Duration) Option {
	return func(cfg *config) { cfg.defaultRunLifetime = d }
}

// EntryOption configures a single call that stores a value.
type EntryOption func(*entryConfig)

type entryConfig struct {
	ttl                    time.Duration
	staleIfError           bool
	staleMaxAge            time.Duration
	staleRetryAfter        time.Duration
	fallbackAfter          time.Duration
	hardTimeout            time.Duration
	runLifetime            time.Duration
	noBackgroundCompletion bool
	eagerRefreshThreshold  float64
}

// WithTTL sets how long the value stays in the cache.
func WithTTL(d time.Duration) EntryOption {
	return func(cfg *entryConfig) { cfg.ttl = d }
}

// WithFallbackAfter makes GetOrSet stop waiting for the factory after d and
// return the stale fallback instead. It applies only when there is a
// fallback. Zero means no fallback delay; a negative d has already expired.
func WithFallbackAfter(d time.Duration) EntryOption {
	return func(cfg *entryConfig) { cfg.fallbackAfter = d }
}

// WithHardTimeout makes GetOrSet stop waiting for the factory after d and
// return the stale fallback if there is one, or ErrFactoryTimeout.
// Zero means no hard timeout; a negative d has already expired.
func WithHardTimeout(d time.Duration) EntryOption {
	return func(cfg *entryConfig) { cfg.hardTimeout = d }
}

// WithRunLifetime limits how long the factory run started by this call can
// keep its key busy. When d elapses, the factory's context is cancelled, the
// next caller starts a new run, and callers still waiting are released with
// ErrFactoryTimeout, or their stale fallback. It overrides the cache's
// default. Zero means no limit; a negative d has already expired.
func WithRunLifetime(d time.Duration) EntryOption {
	return func(cfg *entryConfig) { cfg.runLifetime = d }
}

// WithoutBackgroundCompletion cancels the factory's context once no caller is
// waiting for the run started by this call, instead of letting the factory
// finish in the background and cache its result.
func WithoutBackgroundCompletion() EntryOption {
	return func(cfg *entryConfig) { cfg.noBackgroundCompletion = true }
}

// WithEagerRefresh makes the stored value due for refresh once threshold, a
// fraction of its TTL, has elapsed. A GetOrSet hit on a due value
// returns it at once and refreshes it in the background with its own factory.
// A threshold outside (0, 1) means no eager refresh.
func WithEagerRefresh(threshold float64) EntryOption {
	return func(cfg *entryConfig) { cfg.eagerRefreshThreshold = threshold }
}

// WithStaleIfError lets GetOrSet fall back to an expired value when the factory fails.
//
// It must be given both when the value is stored and when GetOrSet is called.
// maxAge is how long after being stored a value can still serve as a
// fallback. retryAfter is how long a fallback value is then returned
// without calling the factory again.
func WithStaleIfError(maxAge, retryAfter time.Duration) EntryOption {
	return func(cfg *entryConfig) {
		cfg.staleIfError = true
		cfg.staleMaxAge = maxAge
		cfg.staleRetryAfter = retryAfter
	}
}

// resolve applies opts on top of the cache's defaults.
func (c *Cache[V]) resolve(opts []EntryOption) entryConfig {
	cfg := entryConfig{ttl: c.defaultTTL, runLifetime: c.defaultRunLifetime}
	for _, opt := range opts {
		opt(&cfg)
	}
	return cfg
}

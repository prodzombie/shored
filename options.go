package shored

import "time"

// Option configures a Cache.
type Option func(*config)

type config struct {
	clock              Clock
	defaultDuration    time.Duration
	defaultRunLifetime time.Duration
}

// WithClock makes the cache read the time from clock instead of the system clock.
func WithClock(clock Clock) Option {
	return func(cfg *config) { cfg.clock = clock }
}

// WithDefaultDuration sets how long values stay in the cache when Set is given no duration.
func WithDefaultDuration(d time.Duration) Option {
	return func(cfg *config) { cfg.defaultDuration = d }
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
	duration                 time.Duration
	failSafe                 bool
	failSafeMaxDuration      time.Duration
	failSafeThrottleDuration time.Duration
	softTimeout              time.Duration
	hardTimeout              time.Duration
	runLifetime              time.Duration
	noBackgroundCompletion   bool
	eagerRefreshThreshold    float64
}

// WithDuration sets how long the value stays in the cache.
func WithDuration(d time.Duration) EntryOption {
	return func(cfg *entryConfig) { cfg.duration = d }
}

// WithSoftTimeout makes GetOrSet stop waiting for the factory after d and
// return the fail-safe fallback instead. It applies only when there is a
// fallback. Zero means no soft timeout; a negative d has already expired.
func WithSoftTimeout(d time.Duration) EntryOption {
	return func(cfg *entryConfig) { cfg.softTimeout = d }
}

// WithHardTimeout makes GetOrSet stop waiting for the factory after d and
// return the fail-safe fallback if there is one, or ErrFactoryTimeout.
// Zero means no hard timeout; a negative d has already expired.
func WithHardTimeout(d time.Duration) EntryOption {
	return func(cfg *entryConfig) { cfg.hardTimeout = d }
}

// WithRunLifetime limits how long the factory run started by this call can
// keep its key busy. When d elapses, the factory's context is cancelled, the
// next caller starts a new run, and callers still waiting are released with
// ErrFactoryTimeout, or their fail-safe fallback. It overrides the cache's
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
// fraction of its duration, has elapsed. A GetOrSet hit on a due value
// returns it at once and refreshes it in the background with its own factory.
// A threshold outside (0, 1) means no eager refresh.
func WithEagerRefresh(threshold float64) EntryOption {
	return func(cfg *entryConfig) { cfg.eagerRefreshThreshold = threshold }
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

// resolve applies opts on top of the cache's defaults.
func (c *Cache[V]) resolve(opts []EntryOption) entryConfig {
	cfg := entryConfig{duration: c.defaultDuration, runLifetime: c.defaultRunLifetime}
	for _, opt := range opts {
		opt(&cfg)
	}
	return cfg
}

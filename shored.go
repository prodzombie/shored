// Package shored is a typed in-memory cache.
package shored

import (
	"context"
	"sync"
	"time"
)

// defaultDuration is how long a value stays in the cache when no duration is given.
const defaultDuration = 30 * time.Second

// Clock tells the cache the current time.
type Clock interface {
	Now() time.Time
}

type realClock struct{}

func (realClock) Now() time.Time { return time.Now() }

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
	duration time.Duration
}

// WithDuration sets how long the value stays in the cache.
func WithDuration(d time.Duration) EntryOption {
	return func(cfg *entryConfig) { cfg.duration = d }
}

type entry[V any] struct {
	value     V
	expiresAt time.Time
}

// Cache stores values of type V under string keys.
// It is safe for concurrent use by multiple goroutines.
type Cache[V any] struct {
	clock           Clock
	defaultDuration time.Duration

	mu      sync.RWMutex
	entries map[string]entry[V]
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
	}
}

// Set stores value under key, replacing any previous value.
func (c *Cache[V]) Set(ctx context.Context, key string, value V, opts ...EntryOption) error {
	cfg := entryConfig{duration: c.defaultDuration}
	for _, opt := range opts {
		opt(&cfg)
	}
	e := entry[V]{
		value:     value,
		expiresAt: c.clock.Now().Add(cfg.duration),
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries[key] = e
	return nil
}

// Factory produces the value for a key that is missing from the cache.
type Factory[V any] func(ctx context.Context) (V, error)

// GetOrSet returns the value stored under key or, on a miss, the value produced by factory.
// The options apply to the value when it is stored.
func (c *Cache[V]) GetOrSet(ctx context.Context, key string, factory Factory[V], opts ...EntryOption) (V, error) {
	if v, ok, _ := c.Get(ctx, key); ok {
		return v, nil
	}
	v, err := factory(ctx)
	if err != nil {
		var zero V
		return zero, err
	}
	_ = c.Set(ctx, key, v, opts...)
	return v, nil
}

// Delete removes the value stored under key. Deleting a missing key does nothing.
func (c *Cache[V]) Delete(ctx context.Context, key string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.entries, key)
	return nil
}

// Get returns the value stored under key and reports whether it was found.
// A value is found until the instant its duration ends, inclusive.
func (c *Cache[V]) Get(ctx context.Context, key string) (V, bool, error) {
	c.mu.RLock()
	e, ok := c.entries[key]
	c.mu.RUnlock()

	if !ok || e.expiresAt.Before(c.clock.Now()) {
		var zero V
		return zero, false, nil
	}
	return e.value, true, nil
}

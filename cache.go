// Package shored is a typed in-memory cache.
package shored

import (
	"context"
	"sync"
	"time"
)

// defaultDuration is how long a value stays in the cache when no duration is given.
const defaultDuration = 30 * time.Second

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

// Set stores value under key, replacing any previous value.
func (c *Cache[V]) Set(ctx context.Context, key string, value V, opts ...EntryOption) error {
	e := c.newEntry(value, c.resolve(opts))

	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries[key] = e
	return nil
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

// Package shored is a typed in-memory cache.
package shored

import (
	"context"
	"time"
)

// defaultDuration is how long a value stays in the cache when no duration is given.
const defaultDuration = 30 * time.Second

// defaultRunLifetime is how long a factory run can keep its key busy when no
// lifetime is given.
const defaultRunLifetime = time.Minute

// Cache stores values of type V under string keys.
// It is safe for concurrent use by multiple goroutines.
type Cache[V any] struct {
	clock              Clock
	defaultDuration    time.Duration
	defaultRunLifetime time.Duration
	table              *table[V]

	// onJoin, if set, is called when a GetOrSet call attaches to a factory
	// run that is already in progress. Only tests set it.
	onJoin func()

	// onFinish, if set, is called when a factory run has finished, after its
	// result was stored or discarded. Only tests set it.
	onFinish func()
}

// New returns an empty cache.
func New[V any](opts ...Option) *Cache[V] {
	cfg := config{clock: realClock{}, defaultDuration: defaultDuration, defaultRunLifetime: defaultRunLifetime}
	for _, opt := range opts {
		opt(&cfg)
	}
	return &Cache[V]{
		clock:              cfg.clock,
		defaultDuration:    cfg.defaultDuration,
		defaultRunLifetime: cfg.defaultRunLifetime,
		table:              newTable[V](),
	}
}

// Set stores value under key, replacing any previous value.
func (c *Cache[V]) Set(ctx context.Context, key string, value V, opts ...EntryOption) error {
	c.table.set(key, c.newEntry(value, c.resolve(opts)))
	return nil
}

// Delete removes the value stored under key. Deleting a missing key does nothing.
func (c *Cache[V]) Delete(ctx context.Context, key string) error {
	c.table.remove(key)
	return nil
}

// Expire makes the value stored under key a miss, while keeping it available
// as a fail-safe fallback until its max duration ends.
func (c *Cache[V]) Expire(ctx context.Context, key string) error {
	c.table.expire(key)
	return nil
}

// Get returns the value stored under key and reports whether it was found.
// A value is found until the instant its duration ends, inclusive.
func (c *Cache[V]) Get(ctx context.Context, key string) (V, bool, error) {
	e, ok := c.table.get(key)
	if !ok || !e.isFresh(c.clock.Now()) {
		var zero V
		return zero, false, nil
	}
	return e.value, true, nil
}

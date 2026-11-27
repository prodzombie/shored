// Package shored is a typed in-memory cache.
package shored

import (
	"context"
	"math/rand/v2"
	"time"
)

// defaultTTL is how long a value stays in the cache when no TTL is given.
const defaultTTL = 30 * time.Second

// defaultLoadLifetime is how long a loader run can keep its key busy when no
// lifetime is given.
const defaultLoadLifetime = time.Minute

// Cache stores values of type V under string keys.
// It is safe for concurrent use by multiple goroutines.
type Cache[V any] struct {
	// config is embedded, so its fields read as the cache's own: c.clock,
	// c.emit. It is not changed after New returns.
	config

	table *table[V]
}

// New returns an empty cache.
func New[V any](opts ...Option) *Cache[V] {
	cfg := config{clock: realClock{}, defaultTTL: defaultTTL, defaultLoadLifetime: defaultLoadLifetime, rand: rand.Float64}
	for _, opt := range opts {
		opt(&cfg)
	}
	return &Cache[V]{config: cfg, table: newTable[V]()}
}

// Set stores value under key, replacing any previous value.
func (c *Cache[V]) Set(ctx context.Context, key string, value V, opts ...CallOption) error {
	c.table.set(key, c.newEntry(value, c.resolve(opts)))
	c.emit.notify(c.emit.events.Set, ctx, key)
	return nil
}

// Delete removes the value stored under key. Deleting a missing key does nothing.
func (c *Cache[V]) Delete(ctx context.Context, key string) error {
	c.table.remove(key)
	c.emit.notify(c.emit.events.Delete, ctx, key)
	return nil
}

// Expire makes the value stored under key a miss, while keeping it available
// as a stale fallback until its max age ends.
func (c *Cache[V]) Expire(ctx context.Context, key string) error {
	c.table.expire(key)
	c.emit.notify(c.emit.events.Expire, ctx, key)
	return nil
}

// Get returns the value stored under key and reports whether it was found.
// A value is found until the instant its TTL ends, inclusive.
func (c *Cache[V]) Get(ctx context.Context, key string) (V, bool, error) {
	e, ok := c.table.get(key)
	if !ok || !e.isFresh(c.clock.Now()) {
		c.emit.notify(c.emit.events.Miss, ctx, key)
		var zero V
		return zero, false, nil
	}
	c.emit.notify(c.emit.events.Hit, ctx, key)
	return e.value, true, nil
}

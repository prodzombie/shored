package shored

import (
	"math"
	"time"
)

type entry[V any] struct {
	value V

	// expiresAt is the logical expiry: until then the value is fresh.
	expiresAt time.Time

	// keepUntil is the physical limit: until then an expired value can still
	// serve as a stale fallback. Without stale-if-error it is the zero time,
	// so the value is never a fallback.
	keepUntil time.Time

	// eagerAt is when the value becomes due for a refresh in the background.
	// The zero time means the value is never refreshed eagerly.
	eagerAt time.Time

	// refreshScale is the last load duration in nanoseconds times beta.
	refreshScale float64
}

// newEntry builds the entry for value under cfg, starting now.
func (c *Cache[V]) newEntry(now time.Time, value V, cfg callConfig) entry[V] {
	ttl := cfg.ttl
	if cfg.ttlJitter > 0 && cfg.ttlJitter < 1 {
		ttl -= time.Duration(float64(ttl) * cfg.ttlJitter * c.rand())
	}
	e := entry[V]{
		value:     value,
		expiresAt: now.Add(ttl),
	}
	if cfg.staleIfError {
		e.keepUntil = now.Add(cfg.staleMaxAge)
	}
	// A threshold of 1 or more needs no check: the value would be due only
	// after it expired, so a hit never finds it due.
	if cfg.refreshAfter > 0 {
		e.eagerAt = now.Add(time.Duration(float64(ttl) * cfg.refreshAfter))
	}
	return e
}

// A fixed threshold is crossed only after eagerAt. The probabilistic
// check uses the remaining lifetime, including any jitter.
func (e entry[V]) isDue(now time.Time, draw float64) bool {
	if !e.eagerAt.IsZero() && e.eagerAt.Before(now) {
		return true
	}
	return e.refreshScale > 0 && draw < math.Exp(-float64(e.expiresAt.Sub(now))/e.refreshScale)
}

// A failed refresh or stale retry should not start another refresh
// on every hit while the cache is protecting the source.
func (e entry[V]) withoutRefresh() entry[V] {
	e.eagerAt = time.Time{}
	e.refreshScale = 0
	return e
}

// isFresh reports whether e can still be returned at time now.
// A value is fresh until the instant its TTL ends, inclusive.
func (e entry[V]) isFresh(now time.Time) bool {
	return !e.expiresAt.Before(now)
}

// isKept reports whether e can still serve as a stale fallback at time now.
func (e entry[V]) isKept(now time.Time) bool {
	return !e.keepUntil.Before(now)
}

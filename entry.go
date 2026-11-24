package shored

import "time"

type entry[V any] struct {
	value V

	// expiresAt is the logical expiry: until then the value is fresh.
	expiresAt time.Time

	// keepUntil is the physical limit: until then an expired value can still
	// serve as a fail-safe fallback. Without fail-safe it is the zero time,
	// so the value is never a fallback.
	keepUntil time.Time
}

// newEntry builds the entry for value under cfg, starting now.
func (c *Cache[V]) newEntry(value V, cfg entryConfig) entry[V] {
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

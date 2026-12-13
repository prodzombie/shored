package shored

import (
	"context"
	"encoding/json"
	"time"
)

// L2Entry carries a JSON value and its absolute, inclusive deadline.
// Stores must treat Value as immutable.
type L2Entry struct {
	Value     json.RawMessage `json:"value"`
	ExpiresAt time.Time       `json:"expiresAt"`
	KeepUntil time.Time       `json:"keepUntil,omitzero"`
	RefreshAt time.Time       `json:"refreshAt,omitzero"`
	// RefreshScale is beta times the previous load duration in nanoseconds.
	RefreshScale float64 `json:"refreshScale,omitempty"`
}

// L2Store holds entries shared by caches using the same key space and
// JSON value type. Implementations must be safe for concurrent calls and
// respect context cancellation. Get reports an absent key with false, nil.
type L2Store interface {
	Get(ctx context.Context, key string) (L2Entry, bool, error)
	Set(ctx context.Context, key string, e L2Entry) error
	Delete(ctx context.Context, key string) error
}

// WithL2 adds a best-effort shared second level. The cache owner retains
// ownership of the store.
func WithL2(store L2Store) Option {
	return func(cfg *config) { cfg.l2 = store }
}

func (c *Cache[V]) publish(ctx context.Context, key string, w publication, e *entry[V]) error {
	if w.previous != nil {
		<-w.previous
	}
	defer c.table.published(key, w)
	if e == nil {
		return c.l2.Delete(ctx, key)
	}
	data, err := json.Marshal(e.value)
	if err != nil {
		return err
	}
	return c.l2.Set(ctx, key, L2Entry{
		Value: data, ExpiresAt: e.expiresAt, KeepUntil: e.keepUntil,
		RefreshAt: e.eagerAt, RefreshScale: e.refreshScale,
	})
}

func (c *Cache[V]) readL2(ctx context.Context, key string) (entry[V], bool, error) {
	// A local write can already be visible while the store still
	// contains the previous value. Treat it as unavailable until caught up.
	if c.table.writing(key) {
		return entry[V]{}, false, nil
	}
	remote, ok, err := c.l2.Get(ctx, key)
	if err != nil || !ok || remote.ExpiresAt.Before(c.clock.Now()) {
		return entry[V]{}, false, err
	}
	e := entry[V]{
		expiresAt: remote.ExpiresAt, keepUntil: remote.KeepUntil,
		eagerAt: remote.RefreshAt, refreshScale: remote.RefreshScale,
	}
	if err := json.Unmarshal(remote.Value, &e.value); err != nil {
		return entry[V]{}, false, err
	}
	return e, true, nil
}

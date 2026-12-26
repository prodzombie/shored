package shored

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/prodzombie/shored/internal/writequeue"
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
// The cache runs shared Get lookups and backplane reads on its own
// goroutines. If a store or decoder panics or exits either read without
// returning, waiting readers see a miss and L2Error reports the failure.
type L2Store interface {
	Get(ctx context.Context, key string) (L2Entry, bool, error)
	Set(ctx context.Context, key string, e L2Entry) error
	Delete(ctx context.Context, key string) error
}

// VersionedL2Store prevents a slow loader from overwriting a newer
// mutation, even when its cache missed the notification. GetForLoad
// returns a nonempty, opaque version even for a missing key. SetIfVersion
// must compare and replace atomically. A mismatch returns false, nil.
type VersionedL2Store interface {
	L2Store
	GetForLoad(ctx context.Context, key string) (entry L2Entry, version string, found bool, err error)
	SetIfVersion(ctx context.Context, key string, e L2Entry, version string) (bool, error)
}

// WithL2 adds a best-effort shared second level. The cache owner retains
// ownership of the store.
func WithL2(store L2Store) Option {
	return func(cfg *config) { cfg.l2 = store }
}

func (c *Cache[V]) invalidateL2(ctx context.Context, key string, w writequeue.Reservation, action L2Action) (op string, err error) {
	w.Wait()
	defer c.table.published(w)
	if bus, ok := c.l2.(L2Backplane); ok && action == L2Expire {
		return "expire", bus.Expire(ctx, key)
	}
	return "delete", c.l2.Delete(ctx, key)
}

func (c *Cache[V]) writeL2(ctx context.Context, key string, w writequeue.Reservation, e *entry[V], version string) (bool, error) {
	w.Wait()
	defer c.table.published(w)
	data, err := json.Marshal(e.value)
	if err != nil {
		return false, err
	}
	remote := L2Entry{
		Value: data, ExpiresAt: e.expiresAt, KeepUntil: e.keepUntil,
		RefreshAt: e.eagerAt, RefreshScale: e.refreshScale,
	}
	if version != "" {
		return c.l2.(VersionedL2Store).SetIfVersion(ctx, key, remote, version)
	}
	return true, c.l2.Set(ctx, key, remote)
}

func (c *Cache[V]) getL2(ctx context.Context, key string) (entry[V], bool) {
	if ctx.Err() != nil {
		return entry[V]{}, false
	}
	local, p, readCtx := c.table.beginPromotion(ctx, c.clock.Now(), key)
	if p == nil {
		return local, true
	}
	if readCtx != nil {
		// The first caller supplies context values. Its cancellation
		// only ends its own wait, just like any other reader's.
		c.life.Hold()
		go c.fetchForGet(readCtx, key, p)
	}
	select {
	case <-p.read.done:
		return p.read.entry, p.read.found
	case <-ctx.Done():
	case <-c.life.L2Done():
	}
	c.table.leavePromotion(key, p)
	return entry[V]{}, false
}

func (c *Cache[V]) fetchForGet(ctx context.Context, key string, p *promotion[V]) {
	defer c.life.LeaveCall()
	defer p.cancel()
	defer close(p.read.done)
	c.promote(ctx, key, p, func(err error) {
		c.emit.l2Error(ctx, key, "get", err)
	})
}

// A store or JSON decoder can panic or call runtime.Goexit on this
// goroutine. In either case retire the read and release its waiters.
func (c *Cache[V]) promote(ctx context.Context, key string, p *promotion[V], complete func(error)) {
	var failure error
	var reading bool
	defer func() {
		if reading {
			c.table.abandonPromotion(key, p)
			if cause := recover(); cause != nil {
				failure = fmt.Errorf("read panicked: %v", cause)
			} else {
				failure = errors.New("read exited without returning")
			}
		}
		complete(failure)
	}()

	for {
		var version string
		var dest *string
		if p.fromPeer() {
			// A loader can join a peer refresh and use its version.
			dest = &version
		}
		reading = true
		e, ok, err := c.readL2(ctx, key, dest, nil)
		reading = false
		if err != nil {
			// Abandonment and shutdown deliberately cancel the read.
			if !errors.Is(err, ctx.Err()) {
				failure = err
			}
			version = "" // A partial response cannot authorize a write.
		}
		if !c.table.finishPromotion(c.clock.Now(), key, p, e, ok) {
			p.read.entry, p.read.found, p.read.version = e, ok, version
			return
		}
		if ctx.Err() != nil {
			c.table.abandonPromotion(key, p)
			return
		}
	}
}

func (c *Cache[V]) readL2(ctx context.Context, key string, version *string, pending *syncRead[V]) (entry[V], bool, error) {
	if pending != nil {
		select {
		case <-pending.done:
			if version != nil {
				*version = pending.version
			}
			return pending.entry, pending.found, nil
		case <-ctx.Done():
			return entry[V]{}, false, nil
		}
	}
	// A local write can already be visible while the store still
	// contains the previous value. Treat it as unavailable until caught up.
	if c.table.writing(key) {
		return entry[V]{}, false, nil
	}
	var remote L2Entry
	var ok bool
	var err error
	if s, versioned := c.l2.(VersionedL2Store); versioned && version != nil {
		remote, *version, ok, err = s.GetForLoad(ctx, key)
	} else {
		remote, ok, err = c.l2.Get(ctx, key)
	}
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

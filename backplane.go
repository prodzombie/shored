package shored

import (
	"context"
	"io"
	"time"
)

// L2Action is the mutation a peer committed to the shared store.
type L2Action string

const (
	L2Set    L2Action = "set"
	L2Delete L2Action = "delete"
	L2Expire L2Action = "expire"
)

// L2Notification identifies a changed key. The value stays in L2.
type L2Notification struct {
	Key    string
	Action L2Action
}

// L2Backplane is an optional capability of an L2Store. Subscribe starts
// delivering other nodes' mutations in order. The sender must stop and
// close the channel on cancellation. Lost notifications are allowed.
type L2Backplane interface {
	Subscribe(ctx context.Context) (<-chan L2Notification, error)
	// Expire removes the shared entry like Delete, but tells peers to
	// keep any eligible local fallback.
	Expire(ctx context.Context, key string) error
}

// WithBackplaneRefreshLimit bounds concurrent background reads triggered by
// peer Set notifications. The default is 16 per cache. When all slots are
// busy, the key is marked stale and the next request can fetch it from L2.
// A nonpositive limit leaves all refreshes to demand. Invalidation and
// reads requested by callers are independent of this limit.
func WithBackplaneRefreshLimit(n int) Option {
	return func(cfg *config) { cfg.backplaneRefreshLimit = max(0, n) }
}

func (c *Cache[V]) listen(ctx context.Context, bus L2Backplane) {
	slots := make(chan struct{}, c.backplaneRefreshLimit)
	// Complete the first subscription before New returns so the next
	// write can already reach this node.
	messages, err := bus.Subscribe(ctx)
	c.hold()
	go func() {
		defer c.leaveCall()
		for {
			if err == nil {
				for msg := range messages {
					if p := c.table.invalidate(msg, slots); p != nil {
						c.hold()
						go c.synchronize(ctx, msg.Key, p, slots)
					}
				}
				err = io.ErrUnexpectedEOF
			}
			if ctx.Err() != nil {
				return
			}
			c.emit.l2Error(ctx, "", "subscribe", err)
			retry := c.clock.NewTimer(time.Second)
			select {
			case <-ctx.Done():
				retry.Stop()
				return
			case <-retry.C():
				messages, err = bus.Subscribe(ctx)
			}
		}
	}()
}

// Incoming invalidations never enter the outbound write queue.
func (t *table[V]) invalidate(msg L2Notification, slots chan<- struct{}) *promotion[V] {
	t.mu.Lock()
	defer t.mu.Unlock()
	if p := t.promotions[msg.Key]; msg.Action == L2Set && p != nil && p.fromPeer() {
		// The first read may already have captured the previous value.
		// Keep its waiters and request one further read for the burst.
		p.retry = true
		return nil
	}
	switch msg.Action {
	case L2Delete, L2Expire, L2Set:
		if r := t.runs[msg.Key]; r != nil {
			t.unregister(r)
		}
	default:
		return nil
	}
	if msg.Action == L2Delete {
		t.discard(msg.Key)
	} else {
		t.markStale(msg.Key)
		if _, warm := t.entries[msg.Key]; warm && msg.Action == L2Set {
			select {
			case slots <- struct{}{}:
				return t.newPromotion(msg.Key)
			default:
				// Leave the key stale for demand. Never hold up invalidations.
			}
		}
	}
	return nil
}

// Readers arriving after a notification can join its fetch. The table
// publishes the replacement before done closes. The original stale
// entry remains eligible for fallback when the read fails.
type syncRead[V any] struct {
	done    chan struct{}
	entry   entry[V]
	found   bool
	version string
}

func (c *Cache[V]) synchronize(ctx context.Context, key string, p *promotion[V], slots <-chan struct{}) {
	defer c.leaveCall()
	s := &p.read
	var failure error
	for {
		var version string
		e, ok, err := c.readForPromotion(ctx, key, &version)
		if err != nil {
			// Never authorize a write with a partial response. Report
			// failure after releasing waiters, so hooks can read the key.
			failure = err
			version = ""
		}
		if !c.table.finishPromotion(c.clock.Now(), key, p, e, ok) {
			s.entry, s.found, s.version = e, ok, version
			break
		}
	}
	<-slots
	close(s.done)
	c.emit.l2Error(ctx, key, "get", failure)
}

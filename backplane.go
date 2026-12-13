package shored

import "context"

// L2Action is the mutation a peer committed to the shared store.
type L2Action string

const (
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
}

func (c *Cache[V]) listen(bus L2Backplane) {
	ctx, cancel := context.WithCancel(context.Background())
	messages, err := bus.Subscribe(ctx)
	if err != nil {
		cancel()
		c.emit.l2Error(ctx, "", "subscribe", err)
		return
	}
	c.stopListening = cancel
	c.hold()
	go func() {
		defer c.leaveCall()
		for msg := range messages {
			c.table.invalidate(msg)
		}
	}()
}

// Incoming invalidations never enter the outbound write queue.
func (t *table[V]) invalidate(msg L2Notification) {
	t.mu.Lock()
	defer t.mu.Unlock()
	switch msg.Action {
	case L2Delete:
		t.discard(msg.Key)
	case L2Expire:
		t.markStale(msg.Key)
	}
}

package l2redis

import (
	"context"
	"strings"
	"time"

	"github.com/prodzombie/shored"
)

// The first two fields are controlled here. Everything after them is
// the key, including any newlines and non-UTF-8 bytes.
func (s *Store) message(action shored.L2Action, key string) string {
	return s.origin + "\n" + string(action) + "\n" + key
}

// Subscribe waits for Redis to acknowledge the subscription. go-redis
// reconnects automatically. Pub/Sub does not replay missed messages.
func (s *Store) Subscribe(ctx context.Context) (<-chan shored.L2Notification, error) {
	sub := s.client.Subscribe(ctx)
	if err := sub.Subscribe(ctx, s.prefix); err != nil {
		_ = sub.Close()
		return nil, err
	}
	if _, err := sub.ReceiveTimeout(ctx, 5*time.Second); err != nil {
		_ = sub.Close()
		return nil, err
	}
	messages := sub.Channel()
	out := make(chan shored.L2Notification)
	go func() {
		defer close(out)
		defer sub.Close()
		for {
			select {
			case <-ctx.Done():
				return
			case m, ok := <-messages:
				if !ok {
					return
				}
				origin, body, ok := strings.Cut(m.Payload, "\n")
				if !ok || origin == s.origin {
					continue
				}
				action, key, ok := strings.Cut(body, "\n")
				if !ok {
					continue
				}
				select {
				case out <- shored.L2Notification{Action: shored.L2Action(action), Key: key}:
				case <-ctx.Done():
					return
				}
			}
		}
	}()
	return out, nil
}

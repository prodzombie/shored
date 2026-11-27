package shored

import "context"

// Events holds the functions the cache calls when things happen to its keys,
// for logging and debugging. A nil function is not called. Each one receives
// the context of the call that caused the event and the key it is about.
type Events struct {
	// Hit is called when Get finds a value.
	Hit func(ctx context.Context, key string)

	// Miss is called when Get finds no value, or only an expired one.
	Miss func(ctx context.Context, key string)
}

// WithEvents makes the cache report what happens to its keys to events.
func WithEvents(events Events) Option {
	return func(cfg *config) { cfg.events = events }
}

package shored

// OnJoin makes c call fn whenever a GetOrLoad call attaches to a loader run
// that another call already started. It must be called before c is shared.
func OnJoin[V any](c *Cache[V], fn func()) {
	c.onJoin = fn
}

// OnFinish makes c call fn whenever a loader run has finished, after its
// result was stored or discarded. It must be called before c is shared.
func OnFinish[V any](c *Cache[V], fn func()) {
	c.onFinish = fn
}

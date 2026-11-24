package shored

// OnJoin makes c call fn whenever a GetOrSet call attaches to a factory run
// that another call already started. It must be called before c is shared.
func OnJoin[V any](c *Cache[V], fn func()) {
	c.onJoin = fn
}

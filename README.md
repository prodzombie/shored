# shored

## Roadmap

- [x] Store and read typed values with a time-to-live, using a replaceable clock
- [x] `GetOrSet` with stampede protection: concurrent misses share one factory run that keeps going when callers give up
- [x] Fail-safe
- [x] Soft and hard factory timeouts, with background completion
- [x] Option to cancel a timed-out factory instead of letting it finish in the background
- [x] Limit how long a factory run can block its key
- [x] Keep `Set`, `Delete` and `Expire` made during a factory run from being overwritten by it
- [x] Pin edge cases of per-call options
- [x] Eager refresh
- [x] Go-idiomatic names
  - `Factory` -> `Loader`
  - `GetOrSet` -> `GetOrLoad`
  - `ErrFactoryTimeout` -> `ErrLoadTimeout`
  - `WithDuration` -> `WithTTL`
  - `WithDefaultDuration` -> `WithDefaultTTL`
  - `WithFailSafe` -> `WithStaleIfError` RFC 5861
  - `WithSoftTimeout` -> `WithFallbackAfter`
  - `WithHardTimeout` -> `WithTimeout`
  - `WithoutBackgroundCompletion` -> `WithCancelWhenAbandoned`
  - `EntryOption` -> `CallOption`
  - `WithEagerRefresh` -> `WithRefreshAfter`
  - `WithRunLifetime` -> `WithLoadLifetime`
  - `WithDefaultRunLifetime` -> `WithDefaultLoadLifetime`
- [x] TTL jitter
- [x] Event hooks
- [ ] Unify loader completion and lifetime expiration with a channel-based run coordinator
- [ ] Report the end of a load's lifetime in events
- [ ] `Close` that waits for background work
- [ ] Establish baseline benchmarks for cache reads, writes and concurrent loads
- [ ] Bounded capacity with eviction and frequency-based admission (TinyLFU)
- [ ] Evaluate buffered access recording and asynchronous eviction-policy maintenance
- [ ] Benchmark synchronous versus asynchronous eviction-policy maintenance
- [ ] Distributed second level (L2)
- [ ] Probabilistic early refresh
- [ ] Cache-wide default TTL jitter

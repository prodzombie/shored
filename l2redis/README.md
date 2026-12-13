# Sharing entries with Redis

Use [go-redis](https://redis.io/docs/latest/develop/clients/go/) with
Redis 6.2 or newer for [absolute expiry with PXAT](https://redis.io/docs/latest/commands/set/).
Allow reads, writes, scripts and Pub/Sub for the chosen namespace. Keep the
clocks on the nodes and Redis aligned. A reader checks the writer's
nanosecond deadline even when Redis has yet to reclaim the key.

```go
package main

import (
    "context"
    "log"
    "time"

    "github.com/prodzombie/shored"
    "github.com/prodzombie/shored/l2redis"
    "github.com/redis/go-redis/v9"
)

func main() {
    client := redis.NewClient(&redis.Options{Addr: "localhost:6379"})
    defer client.Close()
    c := shored.New[string](
        shored.WithL2(l2redis.New(client, "catalog-v1")),
        shored.WithBackplaneRefreshLimit(16),
        shored.WithEvents(shored.Events{
            L2Error: func(_ context.Context, key string, err error) {
                log.Printf("shared cache %q: %v", key, err)
            },
        }),
    )
    defer func() {
        c.Close()
        <-c.Done()
    }()

    ctx := context.Background()
    if err := c.Set(ctx, "item:42", "pear", shored.WithTTL(time.Minute)); err != nil {
        log.Print(err)
    }
}
```

Create one `Store` per cache. Each store has an identity so it can ignore
its own messages. The go-redis client can be shared. The caller closes it
after all caches finish. Choose a namespace per application, environment
and JSON schema. Pub/Sub channels span Redis database numbers. Only write
Shored records through the adapter.

## What other nodes observe

The first subscription attempt happens during cache construction. A fresh
L1 read needs no network round trip. On a miss, `Get` and `GetOrLoad` try L2
and promote a fresh entry with its original deadlines.

Overlapping `Get` calls for the same key share one lookup within a cache.
The first caller supplies context values. Each caller can stop waiting
by canceling its own context and receives a miss in that case. If all
callers leave, Shored cancels the lookup started by `Get`. A later call
can retry a miss.

Concurrent `GetOrLoad` misses share a separate versioned lookup and any
source load within the node. A plain `Get` never reserves a missing key.
Both methods can join an ongoing refresh started by a peer's message.
The cache owns that refresh, so it continues if all waiting callers leave.

A failed shared read reports one `L2Error`. Each `Get` records its own hit
or miss. Deliberate cancellation of a shared read by the last caller
or by `Close` produces no error event. `Close` requests cancellation of
outstanding reads and stops retries. Wait for `Done` before closing
the Redis client, as a read can take time to return after cancellation.

The adapter [runs a script](https://redis.io/docs/latest/develop/programmability/eval-intro/)
to change the key and publish its action and identity together. No value
travels on the channel. The receiving cache applies each message locally.

| Message | Effect on a peer |
| --- | --- |
| Set or successful conditional write | Supersede the old load. Mark a resident key stale immediately. Start a background read if a slot is free. Readers can join that read. |
| Expire | Mark a resident value stale. Its original maximum age still limits fallback. |
| Delete | Drop the resident value and fallback. |

Each cache has 16 background refresh slots by default. A burst of writes
to a key already being refreshed requests one follow-up read in the
same slot. With all slots busy, the listener continues processing
messages. Other changed keys stay stale until demand or another update.
There is no queue of deferred refreshes. A key absent from L1 never
triggers a background read.

Set `shored.WithBackplaneRefreshLimit(n)` to change this limit. Zero or
a negative number keeps invalidation active and leaves every replacement
to demand. The limit covers only reads triggered by peer notifications.
Direct requests, source loads and early refreshes have their own
lifetimes and can use additional connections. The [burst measurements](../benchmarks/README.md#limiting-backplane-refreshes)
show how much work moves to callers when updated keys are reused.

[Redis Pub/Sub](https://redis.io/docs/latest/develop/pubsub/) provides
at-most-once delivery. A disconnected node can serve an old copy until
its local deadline. Stale-if-error can extend service up to the original
maximum age. Reconnection does not replay missed messages. Choose TTLs
that fit that window. This design does not provide strict consistency.

## Concurrent writers and outages

A load reads the shared version before calling the source, including for
early refresh. Concurrent misses use the same random reservation, which
expires after five minutes. A successful conditional write replaces the
version. A competing write, deletion, expiry or eviction invalidates the
old version. If the check fails, the original waiters still receive the
source result and neither level installs it. Different nodes may run
their loaders concurrently. Explicit `Set` replaces the shared record
unconditionally.

Local capacity controls L1 admission. A versioned write can succeed in
Redis even when TinyLFU rejects local residency. Local eviction does not
invalidate the shared entry.

Configure go-redis timeouts for the application. A shared load's lifetime
includes the lookup, source and publication. On timeout, Shored releases
waiters and requests cancellation. A write already executed by Redis
cannot be recalled. Failed reads act as misses, and a loader without a
trustworthy starting version can only store locally. Failed writes leave
the local result usable. A failed notification refresh leaves demand free
to call the source with the usual fallback rules. `Events.L2Error` reports
these errors, with an empty key for subscription failures. The cache
retries a failed subscription or closed stream after one second. go-redis
also handles reconnects within a live subscription.

## Running the integration tests

Run `REDIS_SERVER=/path/to/redis-server go test -race -count=1 ./...`
from the module root. The tests launch isolated processes on temporary
Unix sockets with TCP and persistence disabled. They also discover
`redis-server` on PATH and skip Redis cases if neither is available.

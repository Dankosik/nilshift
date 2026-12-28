# Distributed pattern studies

[Architecture](../architecture/README.md) · [Decisions](../decisions/README.md) · [Technology stack](../technology.md)

Use these questions to compare failure modes, invariants and trade-offs across implementations and library versions.

## Durability and messaging

* [Transactional Outbox](research/transactional-outbox.md) — Can commit lose an event or rollback publish one?
* [Transactional Inbox](research/transactional-inbox.md) — Can a lost ACK duplicate effects?
* [Dead-letter handling](research/dead-letter-handling.md) — Who recovers work before expiry without duplicates or hidden systemic failures?
* [Saga choreography](research/saga-choreography.md) — What justifies confirmation, holds or compensation?

## Consistency and concurrency

* [Request idempotency](research/request-idempotency.md) — Can cross-replica retries after reply loss duplicate effects or expose conflicts?
* [Optimistic locking](research/optimistic-locking.md) — Which shared constraints can revision checks miss?
* [Distributed lock](research/distributed-lock.md) — How can resources fence stale lease holders beyond local constraints?
* [Cursor pagination](research/cursor-pagination.md) — How can clients resume deterministically across ties, deletions and concurrent writes?

## Resilience, caching, and lifecycle

* [Timeout budget](research/timeout-budget.md) — Do outbound calls leave time to persist and reply?
* [Retry with backoff](research/retry-with-backoff.md) — Does one layer bound and jitter safe retries?
* [Circuit breaker](research/circuit-breaker.md) — Can downstream outages block local replay?
* [Bulkhead](research/bulkhead.md) — Which deadlines survive shared saturation?
* [Cache-aside](research/cache-aside.md) — What bounds staleness, access and fallback load?
* [Request coalescing](research/request-coalescing.md) — Can callers share misses safely across cancellations and permission boundaries?
* [Graceful shutdown](research/graceful-shutdown.md) — Does admission close first, keeping work recoverable and dependencies available through last use?

Choose the smallest sufficient mechanism. Try database constraints or mature libraries before adding coordination.

# Distributed pattern studies

[Architecture](../architecture/README.md) · [Decisions](../decisions/README.md) · [Technology stack](../technology.md)

Use these studies to choose the smallest mechanism that preserves a guarantee. They cover failure modes, invariants and trade-offs independently of implementation and library versions.

## Durability and messaging

| Pattern | Core question |
| --- | --- |
| [Transactional Outbox](research/transactional-outbox.md) | Can commit lose an event or rollback publish one? |
| [Transactional Inbox](research/transactional-inbox.md) | Can a lost acknowledgement cause duplicate committed effects? |
| [Dead-letter handling](research/dead-letter-handling.md) | Who recovers exhausted deliveries before expiry without duplicating effects or hiding systemic failures? |
| [Saga choreography](research/saga-choreography.md) | What evidence lets services confirm, hold or compensate safely? |

## Consistency and concurrency

| Pattern | Core question |
| --- | --- |
| [Request idempotency](research/request-idempotency.md) | Can retries across replicas or lost commit replies duplicate effects or expose conflicts? |
| [Optimistic locking](research/optimistic-locking.md) | When do revision checks reject stale writes yet miss shared constraints? |
| [Distributed lock](research/distributed-lock.md) | When local constraints fall short, how does the resource fence stale lease holders? |
| [Cursor pagination](research/cursor-pagination.md) | How do clients resume deterministically across ties, deletes and concurrent writes? |

## Resilience, caching, and lifecycle

| Pattern | Core question |
| --- | --- |
| [Timeout budget](research/timeout-budget.md) | Do outbound calls leave time to persist and reply? |
| [Retry with backoff](research/retry-with-backoff.md) | Are retries safe, bounded, jittered and owned by one layer? |
| [Circuit breaker](research/circuit-breaker.md) | Can a downstream outage block local replay? |
| [Bulkhead](research/bulkhead.md) | Which workloads meet deadlines when neighbors saturate shared dependencies? |
| [Cache-aside](research/cache-aside.md) | What bounds staleness, access and fallback load on misses? |
| [Request coalescing](research/request-coalescing.md) | Can misses share work safely across cancellations and authorization scopes? |
| [Graceful shutdown](research/graceful-shutdown.md) | Does drain close admission first, preserve recovery and keep dependencies through last use? |

Adopt only patterns required by the failure model. Try database constraints or mature configuration before adding coordination infrastructure.

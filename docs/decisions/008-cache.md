# ADR 008 — Optional Valkey cache for non-authoritative reads

## Decision

Use Valkey only for small public projections that can temporarily return an older committed revision. Authorization, pricing, inventory reservations, writes and idempotent replay stay authoritative. A read that must see a confirmed change goes directly to a sufficiently current source, bypassing both cached values and in-flight reads.

The service chooses the projection, access rules, key, validation, allowed staleness, limits and invalidation point. The platform enforces those choices, accounts for work shared across projections and waits for admitted loads and fills during shutdown. Local coordination requires no remote cache. The optional Redis-protocol client uses verified TLS, explicit trust roots and peer identity, ACL credentials, bounded connections and a single attempt per command. Invalid local settings fail startup. A remote outage leaves readiness dependent on admission and required resources.

* **Independent permissions.** Check access before sharing work and recheck cancellation and current access for each reader before revealing a value or its absence. Cache only validated successes with a short positive TTL. Hits never extend it.
* **Shared work.** Equivalent misses may share one load per replica. Bound the load and any fill together, independently of any reader's cancellation, deadline or request values. A miss or invalid copy permits one fill. A failed lookup by the initiating reader permits a source read only. Other readers cannot change that decision.
* **Confirmed changes.** The application attempts deletion once after a new commit is confirmed and the connection is released, subject to cancellation and shutdown. A failed deletion leaves the write successful. An uncertain commit or a receipt replay triggers no deletion.

## Trade-offs and reversal triggers

* Operator-supplied Redis remains a compatibility target subject to separate license and behavioral verification; never infer full parity from local Valkey checks.
* TTL bounds residence from insertion. An earlier snapshot may fill the cache after a successful deletion, and a new reader can join an old load even with caching disabled. There is no fixed freshness bound from commit. Once old loads finish and their copies expire, a miss against a current source restores the display.
* Immediate withdrawal requires a current publication check at delivery or a separate authoritative path. Revisit the read protocol before promising any strict freshness bound.
* Revisit the client choice if framework adapters gain strict TLS/retry/redaction controls, or if measured workloads require pipelining, clustering, or client-side tracking.

[Cache-aside study](../patterns/research/cache-aside.md) · [Request coalescing study](../patterns/research/request-coalescing.md)

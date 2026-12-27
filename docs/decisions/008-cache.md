# ADR 008 — Optional Valkey cache for non-authoritative reads

## Decision

Use Valkey only for small public projections that can temporarily return an older committed revision. Authorization, pricing, inventory reservations, writes and idempotent replay stay authoritative. A read that must see a confirmed change goes directly to a sufficiently current source, bypassing both cached values and in-flight reads.

The service chooses the projection, access rules, key, validation, allowed staleness, limits and invalidation point. The platform enforces those choices, accounts for work shared across projections and waits for admitted loads and fills during shutdown. Local coordination requires no remote cache. The optional Redis-protocol client uses verified TLS, explicit trust roots and peer identity, ACL credentials, bounded connections and a single attempt per command. Invalid local settings fail startup. A remote outage leaves readiness dependent on admission and required resources.

* **Independent permissions.** The service controls who can initiate work. Only share data that can be loaded and cached independently of the reader. The platform checks cancellation and current access for each reader before revealing a value or its absence, including on hits.
* **Shared work.** Equivalent reads on one replica share the lookup, source read and fill under one deadline independent of any reader's cancellation, deadline or request values. Once admitted, work may finish even if every reader leaves. A miss or invalid copy permits one fill with a validated result. A failed lookup permits only a source read within the remaining budget.
* **Expiration.** Use a short positive TTL by default. Hits never extend it. A service that needs earlier eviction may also attempt deletion once after a new commit is confirmed and the connection is released, subject to cancellation and shutdown. A failed deletion leaves the write successful. An uncertain commit or a receipt replay triggers no deletion.

## Trade-offs and reversal triggers

* Operator-supplied Redis remains a compatibility target subject to separate license and behavioral verification; never infer full parity from local Valkey checks.
* Combining lookups saves cache commands for overlapping reads. Isolated hits pay coordination overhead. Late readers join the existing work even if another replica has populated a newer copy.
* TTL bounds residence from insertion. An earlier snapshot may fill the cache after a successful deletion, and a new reader can join an old load even with caching disabled. There is no fixed freshness bound from commit. Once old loads finish and their copies expire, a miss against a current source restores the display.
* Immediate withdrawal requires a current publication check at delivery or a separate authoritative path. Revisit the read protocol before promising any strict freshness bound.
* Revisit the client choice if framework adapters gain strict TLS/retry/redaction controls, or if measured workloads require pipelining, clustering, or client-side tracking.

[Cache-aside study](../patterns/research/cache-aside.md) · [Request coalescing study](../patterns/research/request-coalescing.md)

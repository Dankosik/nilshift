# ADR 008 — Optional Valkey cache for non-authoritative reads

## Decision

Use Valkey only for small public projections tolerating older committed revisions. Keep authorization, pricing, reservations, writes and replay authoritative. To observe confirmed changes bypass caches and in-flight reads for a sufficiently current source.

Services define projection, access, key, validation, lifetime and load limits. The platform tracks shared work across projections and waits for admitted loads and fills at shutdown. Local coordination works alone. Optional Redis clients require verified TLS, explicit roots and peer identity, scoped ACL credentials, bounded connections, fixed timeouts and one attempt per command. Invalid settings block startup. During outages only admission and required resources govern readiness.

* **Permissions.** Services authorize initiation. Share only reader-independent loads and copies. Check cancellation and current access per reader before disclosing even absence or hits.
* **Shared work.** Equivalent reads per replica share lookup, source read and fill under one deadline independent of readers' cancellation, deadlines and request values. Admitted work can outlive all readers. Misses or invalid copies permit one validated fill. Failed lookups permit only a source read within remaining time.
* **Identity.** Encode components separately to preserve boundaries despite separators. Share results, errors and absence only for identical normalized inputs. Reject mismatches after authorization. Validate stored identity in the service.
* **Fallback.** Require lookup budgets shorter than the shared deadline. Allow time for source reads. Scheduling delays or slow queries can still exhaust it.
* **Expiry.** Set short positive TTLs at fill. Hits never extend them. Only displays use the cache. Writes and replays leave copies intact. Outages add no commit work.

## Trade-offs and reversal triggers

* Operator-supplied Redis remains a compatibility target subject to separate license and behavioral verification; never infer full parity from local Valkey checks.
* Combining lookups saves cache commands for overlapping reads. Isolated hits pay coordination overhead. Late readers join the existing work even if another replica has populated a newer copy.
* TTL starts at insertion. Even deletion at commit allows late fills. Readers can join old loads without caching. Once old loads finish and copies expire, a miss against current data restores freshness.
* Immediate withdrawal requires a current publication check at delivery or a separate authoritative path. Revisit the read protocol before promising any strict freshness bound.
* Revisit the client choice if framework adapters gain strict TLS/retry/redaction controls, or if measured workloads require pipelining, clustering, or client-side tracking.

[Cache-aside study](../patterns/research/cache-aside.md) · [Request coalescing study](../patterns/research/request-coalescing.md)

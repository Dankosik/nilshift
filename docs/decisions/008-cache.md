# ADR 008 — Optional Valkey cache for non-authoritative reads

## Decision

Cache only small public projections tolerating lag. Keep authorization, pricing, reservations, writes and replay authoritative. Read confirmed changes directly from a current source. Outages add no commit work.

Services own projections, initiation rights, keys, validation, lifetime and limits. The platform tracks shared work across projections and drains it at shutdown, even without Redis.

* **Trust.** Require verified TLS, explicit roots and peer identity, scoped ACL credentials, bounded connections, fixed timeouts and one attempt per command. Reject invalid settings at startup. Remote cache outages leave readiness to admission and required resources.
* **Identity.** Products supply normalized components in order. The platform encodes them once for both shared loads and stored copies. Share reader-independent results, errors and absence only for identical normalized inputs. Validate stored identity. Check cancellation and access before disclosure or mismatch, even on hits.
* **Lifetime.** Per replica share lookup, read and fill under one deadline independent of reader state, deadlines and cancellation. Work can outlive all readers. Misses and invalid copies permit one validated fill with short positive nonrenewable TTL.
* **Fallback.** Failed lookups permit only a source read. Reserve time by enforcing a shorter lookup deadline. Scheduling or slow queries can still consume it.

## Trade-offs and reversal triggers

* Verify operator-supplied Redis behavior and licensing separately. Valkey tests cover only Valkey.
* Sharing saves overlapping commands but adds overhead to isolated hits. Readers can join older work even without caching or after another replica fills.
* TTL starts at insertion. Even commit-time deletion allows late fills. Current misses restore freshness once old loads and copies expire. Revisit strict freshness promises. Immediate withdrawal needs publication checks at delivery or authoritative reads.
* Reconsider clients for strict adapter TLS, retry and redaction controls or measured need for pipelines, clusters or tracking.

[Cache-aside study](../patterns/research/cache-aside.md) · [Request coalescing study](../patterns/research/request-coalescing.md)

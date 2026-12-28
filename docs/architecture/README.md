# Architecture and ownership

[Building a service](../building-a-service.md) · [Product vision](../vision.md) · [Conditional editing](conditional-editing.md) · [Messaging](messaging.md) · [Technology stack](../technology.md) · [Decisions](../decisions/README.md)

Copy once ([ADR 003](../decisions/003-distribution.md)) and import per binary. Start with one database and local jobs or split immediately for ownership, isolation or independent releases.

## Four layers of ownership

| Layer | Owns | Delegates |
| --- | --- | --- |
| Service | Use cases, schema, transactions, permissions, OpenAPI/Protobuf, freshness and event meaning | Transport, pools, scheduling and redaction |
| Layer 2 | API, worker, relay, subscriber and migration runners. Atomic enqueue, receipt election, deduplication, redrive and route guards | Business policy, payloads, custom flows and repairs |
| Layer 1 | Independent fail-closed HTTP/gRPC, trust, exact-case configuration, OTel, redaction and database/cache/broker/SaaS clients over stdlib and mature libraries | Assembly, policy and credentials |
| Backend delivery | Generation, static and boundary checks, tests, build inputs and portable diagnostics | Provisioning, hosting, secrets, backups, rollout and paging |

Layer 2 imports Layer 1, never the reverse. Custom routes may use Layer 1 directly. Stateless HTTP starts without database, cache or broker credentials. Local jobs require no broker.

## Conceptual service layout

Separate generated bindings from handwritten code. Inject only required dependencies and keep clients at the edges of business logic.

| Concern | Responsibility |
| --- | --- |
| Entry point & configuration | Validate strict exact-case YAML, initialize redacted logging and wire dependencies. Unwind partial startup and shut down cooperatively on signals in LIFO order. |
| Transport handlers & wire types | Authenticate before parsing protected bodies. Bound and strictly decode payloads. Map outcomes to RFC 9457 problems without leaking internals or scattering telemetry hooks. |
| Use-case logic | Authorize actions and resources. Define transactions, failure policy and partial degradation. |
| Domain rules | Encapsulate independent or shared invariants. Keep simple single-path rules in use cases. |
| Storage & migrations | Own tables, constraints and least-privilege queries. Use one transaction handle for atomic writes. Reserve DDL for a separate migrator. |
| Outbound clients & consumers | Check presence, bounds and consistency before mapping RPC and SDK results to domain values. Decode events and apply rules through an inbox. |

## Synchronous boundaries and partial degradation

* Use OpenAPI REST externally and Protobuf unary mTLS gRPC between services. Separate workloads from users through explicit audience-scoped token exchange ([ADR 004](../decisions/004-contracts.md)).
* Authorize and check saved decisions before peer calls. Release locks and pool slots before network waits.
* Reserve persistence and reply time. Parallelize independent reads and cancel siblings on mandatory failure ([ADR 012](../decisions/012-runtime.md)).
* Only independent previews or displays may explicitly omit optional data. Surface required failures. Never substitute stale or zero prices, permissions or identities.
* Liveness bypasses admission and authentication. Readiness checks admission and required operations only. Exclude optional caches and collectors. Keep local replay outside route-wide breakers.

## Data and cache boundaries

* For [resource reads and cursor pagination](get-and-cursor-pagination.md), check visibility on each read and resume after the last visible row delivered. Exact exports need reproducible views.
* Each service owns its database and migrations. Never access peers' tables directly ([ADR 011](../decisions/011-postgres.md)). Use RPC or durable events ([Messaging](messaging.md)).
* Commit business changes, receipts and durable work atomically. Distinguish confirmed rollback from uncertainty so callers reconcile before retry.
* Share small public projections only among equally entitled readers. Expiry starts at insertion. Late fills and shared snapshots may outlive commits. Confirm by fresh direct read ([ADR 008](../decisions/008-cache.md)).
* Limit display participants before cache access, including subscriptions surviving cancellation. Share a source concurrency limit across views on one pool. Release connection and capacity before filling. Both limits apply during outages and without caching.
* Withdraw readiness and drain HTTP first. Skip new optional writes on drain. Under one budget one owner waits for detached loads and fills, closes cache, flushes telemetry and closes PostgreSQL. If users exceed drain or cleanup budgets, fail with dependencies available until exit.

## Complete means usable

Ship bounded configuration, least privilege, redacted diagnostics, ordered shutdown and explicit recovery without requiring a specific cloud, Kubernetes distribution or mesh.

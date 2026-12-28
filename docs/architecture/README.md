# Architecture and ownership

[Building a service](../building-a-service.md) · [Product vision](../vision.md) · [Conditional editing](conditional-editing.md) · [Messaging](messaging.md) · [Technology stack](../technology.md) · [Decisions](../decisions/README.md)

Copy the platform once ([ADR 003](../decisions/003-distribution.md)). Each executable imports only what it uses. Start with one binary when one database and local jobs suffice. Split services from day one if ownership, failure isolation or independent releases require a network boundary.

## Four layers of ownership

| Layer | Owns | Delegates |
| --- | --- | --- |
| Business services | Use cases, data schema, transaction boundaries, permissions, OpenAPI/Protobuf contracts, freshness rules, event meaning | Transport plumbing, pool lifecycle, scheduling mechanics, signal redaction |
| Assembly chassis (Layer 2) | Opinionated process runners (API, worker, relay, subscriber, migrator) and cross-brick workflow orchestrators (atomic enqueue, receipt-based replay election, deduplication, transactional redrive, route policy guards) | Business rules, payload schemas, custom non-standard flows, operational remediation |
| Standard bricks (Layer 1) | Independent fail-closed primitives over stdlib and mature libraries (HTTP and gRPC serving, auth trust, strict exact-case config, standard OTel and redacted logging, specialist database/cache/broker/SaaS clients) | Cross-brick assembly, product policy, deployment credentials |
| Backend delivery | Contract generation, static/boundary checks, tests, container build inputs, portable observability definitions | Provisioning, hosting, secrets, backups, rollouts, paging |

Layer 2 composes Layer 1. Layer 1 never imports Layer 2. Custom services and routes may call Layer 1 directly. Unused capabilities add no startup or credential requirements. Stateless HTTP needs no database, cache or broker. Local database jobs need no broker.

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

* Use OpenAPI-first HTTP REST externally and Protobuf unary gRPC over mTLS across service boundaries. Separate workload and user identities. Exchange audience-scoped tokens explicitly when acting for users ([ADR 004](../decisions/004-contracts.md)).
* **Lookup before peer, peer outside transaction:** On idempotent writes, check authorization and existing saved decisions locally before calling downstream peers. Keep remote calls outside database transactions so peer latency never holds database locks or pool slots.
* Reserve persistence and response time before outbound calls. Parallelize independent reads and cancel siblings on mandatory failure ([ADR 012](../decisions/012-runtime.md)).
* Only independent displays or previews may explicitly omit optional data. Never substitute zero or stale values for prices, permissions or identities. Surface required dependency failures.
* Liveness bypasses admission and authentication. Readiness checks open admission and required operations. Exclude optional caches and collectors. Avoid route-wide breakers blocking local replay during outages.

## Data and cache boundaries

* For [resource reads and cursor pagination](get-and-cursor-pagination.md), check visibility on each read and resume after the last visible row delivered. Exact exports need reproducible views.
* Each service owns its database and migrations. Never access peers' tables directly ([ADR 011](../decisions/011-postgres.md)). Use RPC or durable events ([Messaging](messaging.md)).
* Commit business changes, receipts and durable work atomically. Distinguish confirmed rollback from uncertainty so callers reconcile before retry.
* Share small public projections only among equally entitled readers. Expiry starts at insertion. Late fills and shared snapshots may outlive commits. Confirm by fresh direct read ([ADR 008](../decisions/008-cache.md)).
* Limit display participants before cache access, including subscriptions surviving cancellation. Share a source concurrency limit across views on one pool. Release connection and capacity before filling. Both limits apply during outages and without caching.
* Withdraw readiness and drain HTTP first. Skip new optional writes on drain. Under one budget one owner waits for detached loads and fills, closes cache, flushes telemetry and closes PostgreSQL. If users exceed drain or cleanup budgets, fail with dependencies available until exit.

## Complete means usable

Every adopted capability ships with explicit configuration bounds, least-privilege roles, redacted diagnostics, ordered shutdown, and a named recovery path. No specific cloud provider, Kubernetes distribution, or service mesh is required.

# The nilshift vision

[Building a service](building-a-service.md) · [Source ownership](decisions/003-distribution.md) · [Backend handoff](decisions/007-release.md) · [Architecture](architecture/README.md)

**Your first commit should be a feature.** The name nilshift reflects where development starts. Give a coding agent a brief and working foundation tonight. Aim for frontend integration and deployment review by morning. You own the Go source and domain model.

## What we solve once

Protected writes check access and commit atomically. After a lost reply, [retry only when permitted](decisions/004-contracts.md#client-recovery) with the original key or resource ID. Otherwise reconcile first. Revocation blocks retrieval.

| Shared infrastructure | Product decisions |
| --- | --- |
| Hardened HTTP/gRPC, strict configuration, redacted logs and OTel | Endpoints, OpenAPI/Protobuf contracts and boundaries |
| Sign-in, fail-closed authentication and transport trust | Accounts, enrollment, organizations, roles and permissions |
| Pools, transactions and commit classification | Tables, queries, uniqueness and replay |
| Durable jobs, transactional outbox and inbox deduplication | Events and reactions |
| Mail API, mandatory-TLS SMTP and payment inquiries | Recipients, templates, billing, timing and cancellation |

## Two-layer platform: standard bricks + thin assembly chassis

Keep handlers focused on domain logic, transactions and business errors.

* **Layer 1** provides independent fail-closed serving, auth, pools, jobs, messaging, caching and outbound adapters over Go stdlib, mature libraries and official SDKs. Avoid custom routers, ORMs, DI, loggers and protocol engines.
* **Layer 2** alone composes those bricks into API, worker, relay, subscriber and migration lifecycles, receipt idempotency, routes and policies. Common assembly standardizes readiness, shutdown and retries. Layer 1 never imports it.

Use ordinary Go handlers, contexts, transactions, loggers and HTTP clients. Allow direct Layer 1 access per route. Keep packages small, documented and locally owned. Avoid proprietary contexts, session wrappers, mandatory hooks, extensive reflection, hidden lifecycles and framework quirks. Challenge costly workarounds while protecting guarantees.

## How backends are assembled

Copy once ([ADR 003](decisions/003-distribution.md)). Import per executable ([Building a service](building-a-service.md)). Unused bricks cost zero bytes. Stateless HTTP needs no database or broker credentials. Build from the guide and packages. Isolate minimal verification examples, synthetic identities and fault injection.

## Two topologies, equally first-class

Preserve business rules, durability and recovery in either topology.

* One service commits state and jobs together in PostgreSQL. Workers run after commit without a broker.
* Independent services use unary mTLS gRPC with explicit user delegation or transactional outbox → JetStream → deduplicating inbox.

Prefer self-hostable open source and open protocols. Isolate SaaS behind thin SDK or protocol adapters. Recheck retries and confirmation before switching providers.

## Where the backend ends

[ADR 007](decisions/007-release.md) assigns backend code, OpenAPI/Protobuf contracts, schemas, grants, broker profiles, build inputs, probes, dashboards, alerts and recovery guidance to backend teams. Frontends consume OpenAPI. Infrastructure owns hosting, secrets, certificates, rollout, monitoring and backups. Test production paths locally in isolation.

## How much is enough

Bound waits, serialize competing writes, survive restarts and expose exhausted retries with safe next actions. Resolve uncertain database, broker and provider replies before retry. Prevent loss, unauthorized access and duplicate irreversible effects.

## What to build and what to remove

Keep infrastructure an overnight agent would otherwise rebuild or need to prevent a production failure. Build ahead for concrete cases. Remove obsolete code, configuration, tests, CI and docs together. Across nilshift revisions products own deployed data, pending work and client obligations.

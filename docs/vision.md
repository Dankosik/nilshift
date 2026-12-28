# The nilshift vision

[Building a service](building-a-service.md) · [Source ownership](decisions/003-distribution.md) · [Backend handoff](decisions/007-release.md) · [Architecture](architecture/README.md)

**Your first commit should be a feature.**

The name nilshift reflects a new starting point. Give a coding agent a brief and working foundation tonight. Aim for a backend ready for frontend integration and deployment review by morning.

Teams own the Go source and define how users, permissions, data and business rules fit together. nilshift handles requests, sign-in, writes, jobs and event delivery.

## What we solve once

For a protected write, authorize the authenticated caller, commit atomically and return a durable reference. Authorized retries recover lost replies. Revocation blocks retrieval.

| Reuse from this repository | Design per product |
| --- | --- |
| Hardened HTTP/gRPC serving, strict config, redacted logging, and standard OTel | API endpoints, OpenAPI/Protobuf contracts, and service boundaries |
| Identity provider integration, fail-closed auth wiring, and transport trust | Accounts, enrollment, organizations, roles, and action permissions |
| Database pool management, transactions, and safe commit classification | Tables, queries, uniqueness rules, and replay semantics |
| Durable jobs, transactional outbox publication, and inbox deduplication | Which business changes emit events and how consumers react |
| Thin provider adapters over official SDKs and open protocols (transactional email via API or mandatory-TLS SMTP, payment gateway inquiry patterns) | Recipients, templates, billing rules, timing, and cancellation policies |

Different domain models share one operational foundation.

## Two-layer platform: standard bricks + thin assembly chassis

Keep handlers in plain Go, focused on domain logic, transaction boundaries and business errors. Two layers handle infrastructure.

* **Layer 1** wraps serving, auth, pools, durable jobs, messaging, caching and outbound/SaaS adapters in independent, opinionated bricks that fail closed.
* **Layer 2** composes only those bricks into API, worker, relay, subscriber and migrator lifecycles, receipt-based idempotency, route policies and request handling. Shared assembly keeps readiness, shutdown and retry safety consistent.

| Dimension | Use | Avoid |
| --- | --- | --- |
| Underneath | Go stdlib, mature specialist libraries, and official SDKs only | Custom routers, ORMs, DI containers, loggers, or protocol engines |
| Business code | Standard Go handlers, contexts, transactions, loggers and HTTP clients | Proprietary contexts, session wrappers or mandatory hooks |
| Custom behavior | Direct Layer 1 access per service or route | All-or-nothing conventions |
| Dependencies | Layer 2 imports Layer 1. Reverse imports are forbidden. Unused bricks cost zero bytes | Database, broker or web dependencies in every binary |
| Agent clarity | Small, readable, repo-owned Go packages with standard docs | Extensive reflection, hidden lifecycles or external framework quirks |

Protect commercial guarantees. Revisit constraints forcing heavy workarounds around standard libraries.

## How backends are assembled

Copy the full platform once ([ADR 003](decisions/003-distribution.md)). Import only what each executable uses ([Building a service](building-a-service.md)). Stateless HTTP builds and runs without database or broker credentials.

Build from the guide and packages. Keep minimal verification examples, synthetic identities and fault injection separate from reusable bricks.

## Two topologies, equally first-class

Start with either topology. Both preserve durability and recovery without rewriting business rules.

* **Single service (no broker):** Commit business state and a durable local job in one PostgreSQL transaction; a background worker executes after commit.
* **Independent services:** Communicate synchronously over unary gRPC with mTLS and explicit user delegation, and asynchronously via transactional outbox → JetStream → transactional inbox with deduplication.

Prefer self-hostable open source and open protocols. Isolate necessary SaaS such as mail or payments behind thin SDK or protocol adapters. Recheck retries and confirmation when switching providers to preserve business rules.

## Where the backend ends

Per [ADR 007](decisions/007-release.md), backend handoff delivers application code, OpenAPI/Protobuf wire contracts, schemas, role grants, broker profiles, container build inputs, health checks, dashboards, alert rules, and recovery guidance. Infrastructure owns hosting, secrets, certificates, rollout, monitoring stacks, and backups; frontend consumes the OpenAPI contract.

Design the production path first and verify it locally against isolated dependencies.

## How much is enough

Bound waits, serialize competing writes, survive restarts and surface exhausted retries with safe next actions. If a database, broker or provider reply is lost, distinguish failure from uncertainty before retrying. Prevent data loss, unauthorized access and duplicate irreversible effects.

## What to build and what to remove

Build ahead for concrete needs. Apply the **overnight-agent test**. Would a new product's agent rebuild this infrastructure or miss a production failure without it? Otherwise remove the code, configuration, tests, CI rules and docs together. nilshift may change between copies. Products own deployed data, pending work and client obligations.

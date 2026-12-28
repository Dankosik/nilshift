# ADR 001 — Go stdlib foundation, standard bricks, and thin assembly chassis

## Decision

Start with Go stdlib for HTTP routing and serving, structured logs, signal cancellation and strict JSON. Use mature libraries and official SDKs for gRPC, PostgreSQL, jobs, JetStream, Redis, OpenTelemetry, generation and SaaS. Add glue only for missing guarantees.

* **Layer 1** isolates TLS, timeouts, admission, probes, auth, telemetry, redaction, drain, commit classification, durable delivery and SaaS in independent fail-closed packages.
* **Layer 2** composes API, worker, relay, subscriber and migration lifecycles, receipt idempotency, route policies and typed handlers consistently.

Both expose ordinary HTTP handlers, multiplexers, middleware and clients, structured loggers, contexts, native pools, transactions and gRPC servers. Bypass Layer 2 for distinct semantics. Generate external HTTP bindings from OpenAPI and unary RPCs and versioned events from Protobuf. Products own assembly and business logic ([ADR 003](003-distribution.md), [ADR 004](004-contracts.md)).

## Package boundaries

Process registration belongs to Layer 2. Transports, drivers and transactional producers must work without runners. Split packages to avoid linking optional drivers or unrelated lifecycles. A process may depend on its producer. Producers must work in caller transactions without starting that process.

## Rejected alternatives

* The former `go-zero` foundation and similar frameworks imposed routing, middleware, logging, signal, configuration and RPC defaults conflicting with security, reliability and Go conventions. Workarounds outweighed savings in code, dependencies and agent effort.
* Custom routers, ORMs, DI, full-API wrappers and mandatory hooks increase learning costs, omissions and upgrade work.
* Per-service wiring invites drift in middleware order, auth readiness, timeouts, idempotency and shutdown.

## Trade-offs and reversal triggers

* Standard conventions for exact-case YAML, OpenTelemetry semantics and OpenAPI tools sacrifice custom formatting for less glue and familiar workflows for developers and agents.
* Challenge local rules requiring substantial reflection, forked adapters or stdlib bans before writing workarounds.
* Reconsider libraries when failure semantics, maintenance or licensing conflict with commercial requirements.

[Building a service](../building-a-service.md) · [Runtime defaults](012-runtime.md) · [Technology stack](../technology.md)

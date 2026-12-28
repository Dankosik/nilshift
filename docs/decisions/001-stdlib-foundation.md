# ADR 001 — Go stdlib foundation, standard bricks, and thin assembly chassis

## Decision

nilshift combines Go standard library primitives, mature specialist libraries, and thin adapters for official SDKs. Both layers expose ordinary Go types to business code.

* **Selection.** Start with Go stdlib for HTTP serving and routing, structured logs, signal cancellation and strict JSON. Then use mature libraries and official SDKs for gRPC, PostgreSQL, jobs, JetStream, Redis, OpenTelemetry, OpenAPI and Protobuf generation and SaaS. Add glue only for missing production guarantees.
* **Layer 1.** Implement TLS, timeouts, admission, outer probes, auth, standard OpenTelemetry, redaction, graceful drain, commit classification, durable delivery and SaaS adapters once in independent fail-closed bricks. Each binary pays only for imports.
* **Layer 2.** Compose Layer 1 into consistent API, worker, relay, subscriber and migrator lifecycles, receipt-based idempotency, route policies and typed handler helpers. Services reuse this thin assembly chassis without manual wiring.
* **Go boundaries.** Both layers expose ordinary HTTP handlers, multiplexers, middleware, structured loggers, contexts, native pools and transactions, standard HTTP clients and native gRPC servers. Services and routes may use Layer 1 directly for distinct semantics.
* **Contracts.** Generate external HTTP bindings from OpenAPI and unary RPCs and versioned events from Protobuf. Own application assembly and business logic directly ([ADR 003](003-distribution.md), [ADR 004](004-contracts.md)).

## Package boundaries

Process registration belongs to Layer 2. Transports, drivers and transactional producers must work without runners. Split packages to avoid linking optional drivers or unrelated lifecycles. A process may depend on its producer. Producers must work in caller transactions without starting that process.

## Rejected alternatives

We rejected three approaches after evaluating their costs.

* **Umbrella frameworks.** The previous `go-zero` foundation and similar frameworks imposed routing, middleware, logging, signal, configuration and RPC defaults conflicting with security, reliability and native Go conventions. Workarounds cost more code, dependencies and agent effort than they saved.
* **Custom engines.** Proprietary routers, ORMs, DI containers, full-API wrappers and mandatory handler hooks increase learning and upgrade costs and invite omissions. Favor thin assembly preserving Go types and direct access.
* **Unassembled helpers.** Hand-wiring middleware order, auth readiness, transport timeouts, idempotency and shutdown in every service invites drift and subtle production errors.

## Trade-offs and reversal triggers

* Standard conventions for exact-case YAML, OpenTelemetry semantics and OpenAPI tools sacrifice custom formatting for less glue and familiar workflows for developers and agents.
* Challenge local rules requiring substantial reflection, forked adapters or stdlib bans before writing workarounds.
* Reconsider libraries when failure semantics, maintenance or licensing conflict with commercial requirements.

[Building a service](../building-a-service.md) · [Runtime defaults](012-runtime.md) · [Technology stack](../technology.md)

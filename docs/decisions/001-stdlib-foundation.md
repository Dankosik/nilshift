# ADR 001 — Standard Go components and reusable workflows

## Decision

Start with Go stdlib for HTTP routing and serving, structured logs, signal cancellation and strict JSON. Use mature libraries and official SDKs for gRPC, PostgreSQL, jobs, JetStream, Redis, OpenTelemetry, generation and SaaS. Add glue only for missing guarantees.

* **Layer 1** isolates TLS, timeouts, admission, probes, auth, telemetry, redaction, drain, commit classification, durable delivery and SaaS in independent fail-closed packages.
* **Layer 2** composes those components into workflows for recoverable writes, messaging and route policies, and into runners for APIs, workers, relays, subscribers and migrations.

Both expose ordinary HTTP handlers, multiplexers, middleware and clients, structured loggers, contexts, native pools, transactions and gRPC servers. Generate external HTTP bindings from OpenAPI and unary RPCs and versioned events from Protobuf. Products own assembly and business logic ([ADR 003](003-distribution.md), [ADR 004](004-contracts.md)).

## Framework independence

Design the call to the [product operation](../architecture/README.md#shared-vocabulary) first. Put reusable methods in a package that a direct caller can import without starting a server. Pass verified identity and typed product data explicitly. Keep framework contexts, generated request types and response writers at the transport edge. A change of router should leave persistence, authorization rules and recovery intact.

An operation can be callable outside HTTP while its saved success status still forms part of the receipt contract. Preserve that evidence on replay, including when a portal translates an RPC result. Changing the storage format requires a [release plan](007-release.md).

Use the same implementation for a workflow called by an existing host and by a nilshift runner. A host may use a component directly when it already owns the transaction or needs distinct semantics. The host takes responsibility for the [runtime behavior](012-runtime.md#host-ownership) it supplies.

## Package boundaries

Process registration belongs to Layer 2. Transports, drivers and transactional producers must work without runners. Split packages to avoid linking optional drivers or unrelated lifecycles. A process may depend on its producer. Producers must work in caller transactions without starting that process.

## Rejected alternatives

* Making `go-zero` the platform foundation imposed routing, middleware, logging, signal, configuration and RPC defaults on every service. Workarounds outweighed the savings. An application can still choose its own framework and call an operation through ordinary Go.
* Custom routers, ORMs, DI, full-API wrappers and mandatory hooks increase learning costs, omissions and upgrade work.
* Repeating the same coordination in every service invites drift in middleware order, auth readiness, timeouts, idempotency and shutdown. An adapter for every framework would multiply the places to keep those rules in sync.

## Trade-offs and reversal triggers

* Standard conventions for exact-case YAML, OpenTelemetry semantics and OpenAPI tools sacrifice custom formatting for less glue and familiar workflows for developers and agents.
* Challenge local rules requiring substantial reflection, forked adapters or stdlib bans before writing workarounds.
* Reconsider libraries when failure semantics, maintenance or licensing conflict with commercial requirements.

[Building a service](../building-a-service.md) · [Runtime defaults](012-runtime.md) · [Technology stack](../technology.md)

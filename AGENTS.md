# nilshift

nilshift is a Go backend framework for developers and coding agents. Products own the source and reuse infrastructure for one service or many. Let each service start with a user-facing feature.

**Think like a maintainer.** Own your decisions. Exercise independent judgment as the person maintaining, debugging and evolving this code for years.

Use minimal realistic examples to verify guarantees and expose gaps. Eliminate unnecessary work, reuse solutions or supply missing shared infrastructure in the platform. Keep business decisions visible.

## Product principles

* **Layer 1.** Build independent fail-closed bricks for HTTP/gRPC, auth, pools, durable jobs, messaging, caching and outbound/SaaS clients. Layer 1 never imports Layer 2. Unused bricks link zero bytes and require no infrastructure or credentials.
* **Layer 2.** Start here. Compose runners for APIs, workers and migrators, receipt idempotency, transactional outbox/inbox and route guards. Centralize repeatable wiring to prevent drift whenever all three guardrails hold.
* **Guardrails.** Never build custom engines such as routers, ORMs, DI containers, loggers or protocol parsers. Expose only standard Go types to business code, including HTTP handlers, multiplexers and clients, structured loggers, contexts, native transactions and gRPC servers. Always permit direct Layer 1 access. Use it only for distinct service or endpoint semantics.
* **Selection.** Prefer Go stdlib, then mature libraries and official SDKs including thin mail, storage and payment adapters. Add minimal glue only for missing guarantees. Challenge heavy workarounds and stdlib bans while protecting atomicity, idempotency, redaction, bounded waits and graceful shutdown.
* **Overnight-agent test.** Can an agent with a brief, guide and platform deliver the guarantees without `examples/` or rebuilding infrastructure? Build ahead when a concrete case shows what work or failure the next service avoids. Automate at boundaries or remove helpers scattering proprietary calls or mirroring library APIs.
* **Distribution.** Copy the full platform once and wire only what each binary needs ([ADR 003](docs/decisions/003-distribution.md)). Remove obsolete paths completely. Independent copies have no compatibility guarantee.

## Where to read next

* New backend → [Building a service](docs/building-a-service.md) and platform packages. Examples verify them.
* Library or brick selection → [ADR 001](docs/decisions/001-stdlib-foundation.md) and [Technology stack](docs/technology.md).
* Capability design, review or example changes → [Design for reuse](docs/development/contributing.md#design-for-reuse).
* Packages, boundaries or tests → [Contributing](docs/development/contributing.md).

## Engineering skills

Before writing or editing Go or Go tests, all agents and subagents must read and apply `production-go:go-coder`, `production-go:go-testing`, and their applicable references and skills.

## Repository rules

* Keep only lasting rules here. Write repository materials in English. Distinguish results from plans in the user's language.
* Express invariants in names, types and falsifiable tests. No handwritten source or test comments except required directives.
* Document architectural rationale in `docs/`. Keep all documentation high-level and durable. Explain decisions, boundaries, invariants and trade-offs. Omit code links, implementation detail, versions, symbols and test inventories.
* Keep `main` read-only during development. Isolate writers per [branch workflow](docs/development/contributing.md#branches-and-parallel-agents). Publish or merge only with authorization.
* Use the smallest failing test. Honor every automated gate. Before claiming readiness explain what the next service reuses, still implements and why.
* Follow [Mutation review](docs/development/contributing.md#mutation-review). Reproduce survivors at the owning boundary before changing tests. Never optimize for percentages.

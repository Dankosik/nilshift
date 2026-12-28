# nilshift

nilshift is a Go backend framework for developers and coding agents. Products own their source copy. Design reusable infrastructure for one service or many so each can start with a user-facing feature.

**Think like a maintainer.** Own your code and decisions. Exercise independent judgment as the person who will maintain, debug and evolve this project for years.

**Examples verify the platform and expose gaps.** Use the smallest realistic scenario proving each guarantee. Where another product would rebuild infrastructure, eliminate unnecessary work, reuse a solution or add the missing platform mechanism. Simplify the example and keep business decisions visible.

## Product principles

* **Two layers**
  * **Layer 1** provides independent, opinionated, fail-closed bricks over Go stdlib and mature libraries for HTTP/gRPC, auth, database pools, durable jobs, messaging, caching and outbound/SaaS adapters. Unused bricks link zero bytes and require no infrastructure or credentials.
  * **Layer 2** is a thin assembly chassis. Compose bricks into API, worker and migrator lifecycles, receipt-based idempotency, transactional outbox/inbox runners and route policy guards to prevent manual wiring and drift.
* **Three guardrails.** Never build custom engines (routers, ORMs, DI containers, loggers or protocol parsers). Expose only standard Go types to business code (HTTP handlers, multiplexers and clients, structured logging, contexts, native transactions and gRPC servers). Always allow direct Layer 1 access for custom services or endpoints.
* **Assembly.** Start at Layer 2. Use Layer 1 directly only for distinct business semantics. Move repeatable multi-brick assembly into Layer 2 whenever it meets all three guardrails.
* **Selection order.** Prefer Go stdlib, then mature libraries and official SDKs including thin SaaS adapters for email, storage or payments. Add thin platform glue only for missing production guarantees.
* **Rigor.** Protect atomicity, idempotency, redaction, bounded waits and graceful shutdown. Challenge constraints requiring heavy workarounds or banning stdlib packages before accepting them.
* **Overnight-agent test.** Without `examples/`, can an agent deliver the same guarantees from a brief, guide and platform without rebuilding infrastructure? Build ahead when a concrete scenario shows work or failure avoided. Automate at the boundary or delete helpers that scatter proprietary calls through handlers or mirror entire library APIs.
* **Distribution.** Copy the full platform once and wire only what each binary needs ([ADR 003](docs/decisions/003-distribution.md)). Layer 1 never depends on Layer 2. Delete obsolete paths completely. Independent copies have no backward-compatibility guarantee.

## Where to read next

* Building a new product backend → [Building a service](docs/building-a-service.md) (primary guide alongside the platform packages; examples verify the platform).
* Choosing or replacing a library or brick → [ADR 001](docs/decisions/001-stdlib-foundation.md) and [Technology stack](docs/technology.md).
* Designing or reviewing a capability, or changing an example → [Design for reuse](docs/development/contributing.md#design-for-reuse).
* Changing platform packages, boundaries, or tests → [Contributing](docs/development/contributing.md).

## Engineering skills

Before writing or editing Go or Go tests, all agents and subagents must read and apply `production-go:go-coder`, `production-go:go-testing`, and their applicable references and skills.

## Repository rules

* Keep only lasting rules here. Write repository materials in English; distinguish verified results from plans in the user's language.
* Express invariants through clear names, types, and falsifiable tests, and rationale in `docs/`; keep handwritten source and tests free of comments except required tool directives.
* Keep documentation strictly high-level and durable: record decisions, boundaries, invariants, and trade-offs. Do not link to code files, mirror implementation details, or list versions, symbols, or test inventories that live in code and manifests.
* Keep `main` read-only during development. Isolate each writer, follow the [branch workflow](docs/development/contributing.md#branches-and-parallel-agents), and publish or merge only when authorized.
* Use the smallest test exposing a failure, honor all automated repository gates, and before claiming readiness state what the next service reuses, still implements, and why.
* When reviewing test strength, follow [Mutation review](docs/development/contributing.md#mutation-review). Reproduce survivors at the owning boundary before changing tests. Never optimize for a mutation percentage.

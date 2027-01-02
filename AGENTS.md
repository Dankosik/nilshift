# nilshift

nilshift is a composable backend platform for Go. Developers and coding agents can start a service with the complete stack or bring a capability into an existing application. Products own the source and business decisions.

**Think like a maintainer.** Own your decisions. Exercise independent judgment as the person maintaining, debugging and evolving this code for years.

Design APIs from the caller's side. Start with one user action and show the Go code a service author writes, including setup, failure handling and recovery. Check what the next operation would repeat. Keep product rules visible.

## Product principles

* **Layer 1.** Build independent fail-closed components for HTTP/gRPC, auth, pools, durable jobs, messaging, caching and outbound/SaaS clients. Layer 1 never imports Layer 2. Unused components link zero bytes and require no infrastructure or credentials.
* **Layer 2.** Compose reusable workflows and process runners from the same components. Start new services here. In an existing host, reuse the smallest workflow that provides the required guarantees. Keep direct Layer 1 access for distinct semantics or caller-owned transactions.
* **Operations.** Put reusable methods in an importable product package. Pass verified identity explicitly for protected actions, with a separate key and typed input for keyed writes. Keep framework and generated wire types at the transport edge. Recheck access on writes, reads and replay.
* **Ownership.** Give each transaction, retry policy and resource lifetime one owner. Keep changes and mandatory work atomic. Preserve the distinction between rollback and an unknown outcome. A host that supplies the server or pool owns admission, readiness, drain and release of its resources.
* **Guardrails.** Never build custom engines such as routers, ORMs, DI containers, loggers or protocol parsers. Expose standard Go types to business code, including handlers, multiplexers, clients, structured loggers, contexts, native transactions and gRPC servers. Avoid framework-wide wrappers and mandatory nilshift contexts.
* **Selection.** Prefer Go stdlib, then mature libraries and official SDKs including thin mail, storage and payment adapters. Add minimal glue only for missing guarantees. Challenge heavy workarounds and stdlib bans while protecting atomicity, idempotency, redaction, bounded waits and graceful shutdown.
* **Overnight-agent test.** Can an agent with a brief, guide and platform deliver a usable feature and its recovery without `examples/` or rebuilding infrastructure? Build ahead when a concrete case shows what work or failure the next service avoids.
* **Distribution.** Products own one source copy. Copy the full platform by default and wire only what each binary needs ([ADR 003](docs/decisions/003-distribution.md)). Hand off the [generator inputs](docs/building-a-service.md#build-the-first-http-operation) with protected HTTP contracts and verify regeneration in the product copy. Remove obsolete paths completely. Independent copies have no compatibility guarantee.

## Where to read next

* Product direction → [Vision](docs/vision.md), [shared vocabulary](docs/architecture/README.md#shared-vocabulary) and [roadmap](docs/roadmap.md). Check the current source before treating a proposal or experiment as supported behavior.
* New backend → [Define the operation first](docs/building-a-service.md#define-the-operation-first) and use the smallest suitable runner.
* Existing application → [Use an existing server](docs/building-a-service.md#use-an-existing-server) and [choose the transaction boundary](docs/building-a-service.md#choose-the-transaction-boundary).
* Component selection → [ADR 001](docs/decisions/001-stdlib-foundation.md) and [Technology stack](docs/technology.md).
* API design, review or example changes → [Design for reuse](docs/development/contributing.md#design-for-reuse).
* Packages, boundaries or tests → [Contributing](docs/development/contributing.md).

## Engineering skills

Before writing or editing Go or Go tests, all agents and subagents must read and apply `production-go:go-coder`, `production-go:go-testing`, and their applicable references and skills.

## Repository rules

* Keep only lasting rules here. Write repository materials in English. Distinguish results from plans in the user's language.
* Express invariants in names, types and falsifiable tests. Allow concise `godoc` comments on packages and exported Go declarations in non-test files; forbid inline, unexported, block and test comments except required directives.
* Document architectural rationale in `docs/`. Keep ADRs and architecture docs high-level and durable (omit code links, implementation detail, versions, symbols and test inventories). User-facing quickstarts and task guides may include concise runnable Go snippets.
* Keep `main` read-only during development. Isolate writers per [branch workflow](docs/development/contributing.md#branches-and-parallel-agents). Publish or merge only with authorization.
* Use the smallest failing test. Honor every automated gate. Before claiming readiness explain what the next service reuses, still implements and why.
* Follow [Mutation review](docs/development/contributing.md#mutation-review). Reproduce survivors at the owning boundary before changing tests. Never optimize for percentages.

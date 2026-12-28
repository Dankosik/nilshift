# ADR 009 — Ordinary Go repository and boundary enforcement

## Decision

Use one ordinary Go module with automated boundaries and no custom meta-tooling.

* Platform packages must compile and pass standalone tests without Docker or harness imports ([ADR 003](003-distribution.md)).
* Examples demonstrate real callers, contracts, SQL migrations and policy without importing each other.
* Lint direct layer imports. Use pure Go checks for cross-example and transitive isolation, registered test tags, banned modules and cross-platform builds.
* Isolate signal-owning runtimes, broker clients and DDL runners by package. Producers, migrators and stateless APIs link only their dependencies.
* Generate bindings, validate configuration and verify tests in Go. Separate fast defaults from opt-in integration and live-provider suites. CI rejects silent skips, empty runs and incomplete executions.
* Generate optional TypeScript declarations from service OpenAPI. Separate CI verifies typed Fetch against mounted Go services. Exclude Node from Go builds, standard generation checks and runtime images.

## Consequences

Check development and deployment binaries. Minimal HTTP excludes storage and telemetry export, shared reads exclude cache and database drivers and ordinary subscribers exclude jobs. Run a separate product with selected configuration and grants alone.

Repository-wide checks catch cross-package regressions without custom selection. Markdown-only changes can use documentation linting. Synthetic runs cover only exercised boundaries. Products verify production artifacts, providers and rollouts ([ADR 007](007-release.md)).

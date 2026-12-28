# Contributing to nilshift

[Building a service](../building-a-service.md) · [Product vision](../vision.md) · [Architecture](../architecture/README.md) · [Decisions](../decisions/README.md)

## Branches and parallel agents

### Start from an explicit base

* Keep `main` read-only during development. Always fetch `origin/main` and branch from `origin/main` or an explicit coordinator integration commit.
* Isolate each concurrent writer on its own branch, worktree/checkout, local ports, container project, and test database (read-only agents may share a checkout).

### Coordinate changes

* Give each writer explicit ownership of its branch, checkout path, and changed files; assign every shared contract, generated binding, migration, or module file to a single owner.
* Only the branch owner syncs or rebases that branch. Stage only your own paths, commit work locally, and never use `git stash` across linked worktrees (stashes are shared).
* Check overlap against `origin/main` before validation, PR creation, and merge. Rebase private unpushed branches before first push; on published shared branches, merge the base when paths overlap to preserve history.

### Integrate and clean up

* Report commit SHA, changed paths, executed checks, and any unverified gaps.
* Push and merge only when explicitly authorized. After a PR merges, fast-forward clean local `main` and retire the clean merged worktree and local branch.

## Implementation and verification

### Design for reuse

What would another product have to design, implement and test for the same guarantee? One realistic case can justify shared infrastructure.

* **Products choose policy.** Keep domain rules, permissions, schemas, queries and failure consequences in services. Identify the distinct guarantees justifying direct Layer 1 use.
* **The platform implements mechanisms.** Keep Layer 1 independent of Layer 2 and unrelated capabilities. Assemble repeatable workflows in Layer 2. Products choose shareable reads and concurrency limits. A shared loader enforces limits and tracks unfinished work after the first reader disconnects.
* **Simplify first.** Reuse packages, Go primitives or mature libraries. Challenge constraints requiring heavy adapters. Preserve ordinary Go types and direct brick access. Avoid custom engines and helpers forcing callers to reconstruct workflows through configuration or callbacks ([ADR 001](../decisions/001-stdlib-foundation.md)).
* **Retire obsolete paths.** Respect boundaries between one-shot migrations and long-running servers. Remove superseded code, configuration, tests, CI rules and docs together ([ADR 003](../decisions/003-distribution.md)).

Review the call site. Identify the component guaranteeing behavior and decisions left to the product. Running a copied example verifies only that application. Report infrastructure another service would still rebuild. Example fixes or additional verification can stand alone.

### Code, contracts, and documentation rules

* Build directly on Go stdlib, mature libraries, and official SDKs; document concrete missing guarantees before adding thin platform glue.
* Express invariants through clear names, types, and falsifiable tests, and architectural rationale in `docs/`; keep handwritten source and tests free of comments except required tool directives.
* Never hand-edit generated OpenAPI or Protobuf bindings; edit the contract source, regenerate cleanly, and verify a clean second pass. Preserve applied migration history in adopting products.
* Keep documentation strictly high-level and durable: update ADRs or architectural docs when high-level contracts, boundaries, or recovery models change, without adding links to source files, Go symbols, versions, or test inventories.

### Credential flow checks

CI runs CodeQL clear-text logging and log injection checks. Enable the credential category only here. Model sources by Go package, type and member. Module-relative packages follow the main module. SDK paths stay fixed. Findings fail CI. Review values at source and log only safe fields.

Run `bash dev/codeql/check.sh` in a disposable checkout with Go, jq and CodeQL CLI bundle on PATH. Autobuild may change dependencies. Test model changes in a separate product copy with a direct leak under a neutral name and a safe event. Inspect actual JSON for formatting and container leaks static analysis may miss.

### Test design and placement

Assign each invariant to the boundary making the promise. Keep tests only for plausible handwritten defects that would otherwise escape that layer.

* **Platform packages** must pass untagged, Docker-free unit tests in product copies. Never import harnesses or cross-service flows. Only tests may import co-located test helpers in platform subtrees.
* **Examples** verify platform contracts, wiring, schemas, grants and integration with minimal scenarios. Avoid duplicating package matrices or building exhaustive catalogues.
* **Cross-boundary suites** verify processes, authentication, contracts and resilience. Exercise real processes end to end without database shortcuts.
* **Adoption suites** verify source copying, module rewriting, regeneration and container boundaries.
* **Assertions.** Pair every negative or refusal with a positive control. Test redaction with realistic canaries across errors, panics and unmatched routes.
* **Integration.** Use real transports and databases over internal mocks. Share disposable containers per package with isolated data. Synchronize by barriers or polling, never fixed sleeps.
* **Execution.** Use registered tags only. Verify targeted suites run without skips or empty selections.

### Mutation review

Challenge handwritten platform assertions with mutations on changed lines or the affected package for test-only changes. Regular suites remain authoritative. Mutation reports are advisory because package tests see only part of cross-boundary contracts.

* Verify a passing baseline and intended coverage. Separate untested code, empty selections, timeouts and tool failures from tested mutations.
* Replay survivors at the owning boundary including relevant dependents. Add the smallest observable example only for reachable defects still passing. Verify original success and mutation failure for the intended reason. Explain equivalent behavior without duplicate assertions or suppression.
* For transaction order, SQL predicates, acknowledgements or defensive copies missed by operators, inject one fault in a disposable copy. Exercise the real boundary and report separately from automated results.

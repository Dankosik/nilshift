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

Imagine another product that needs the same technical guarantee. What infrastructure would its developers have to design, implement and test again? A single realistic use case can justify solving that problem in the platform.

* **Products choose the policy.** Keep domain rules, permissions, schemas, queries and business consequences of failure in the service. When a workflow needs different guarantees, identify the difference that warrants using Layer 1 directly.
* **The platform implements the mechanism.** Keep Layer 1 bricks independent of Layer 2 and unrelated capabilities. Use Layer 2 for repeatable assembly. For example, a product decides which reads may share a result and sets the concurrency limit. A shared loader should enforce that limit and track unfinished work even after the first reader disconnects.
* **Remove complexity before moving it.** Reuse existing packages, Go primitives or mature libraries where they suffice. Challenge constraints that force heavy adapters. Keep ordinary Go types and direct access to the underlying bricks. Avoid custom engines and helpers that make each caller reconstruct the workflow through configuration or callbacks ([ADR 001](../decisions/001-stdlib-foundation.md)).
* **Retire superseded paths.** Respect process boundaries such as one-shot migrations and long-running servers. Remove obsolete code, configuration, tests, CI rules and docs together ([ADR 003](../decisions/003-distribution.md)).

Review the resulting call site. Show which platform component provides the guarantee and which decisions the product still owns. Running a copied example verifies that application. If a new service would still have to reproduce the infrastructure, report the remaining gap. An example fix or additional verification can be a valid result on its own.

### Code, contracts, and documentation rules

* Build directly on Go stdlib, mature libraries, and official SDKs; document concrete missing guarantees before adding thin platform glue.
* Express invariants through clear names, types, and falsifiable tests, and architectural rationale in `docs/`; keep handwritten source and tests free of comments except required tool directives.
* Never hand-edit generated OpenAPI or Protobuf bindings; edit the contract source, regenerate cleanly, and verify a clean second pass. Preserve applied migration history in adopting products.
* Keep documentation strictly high-level and durable: update ADRs or architectural docs when high-level contracts, boundaries, or recovery models change, without adding links to source files, Go symbols, versions, or test inventories.

### Credential flow checks

The CI audit runs the standard CodeQL checks for clear-text logging and log injection. Enable the credential category only for this analysis. The model describes sources by Go package, type and member. Module-relative packages follow the main module, while external SDK paths stay fixed. A finding fails the audit. Review the value at its source and log only safe fields.

To reproduce the audit, run `bash dev/codeql/check.sh` from a disposable checkout with Go, jq and the CodeQL CLI bundle on the path. Go autobuild can update dependency files. When changing a source model, check a direct leak under a neutral field name and a safe event in a separate product copy. Use the actual JSON output to check formatting and containers, which static analysis can miss.

### Test design and placement

Give every invariant one clear owner at the real boundary that makes the promise. Keep a test only if a plausible bug in handwritten production code turns it red and would slip past the owning layer:

* **Platform packages:** Own standalone, Docker-free contracts so every platform package passes untagged unit tests when copied out into a product; never import test harnesses or cross-service flows. Co-located test-only helper packages inside a platform subtree may be imported only by tests, never by production packages.
* **Verification examples:** Keep examples minimal and focused on proving platform contracts, wiring, schemas, role grants, and integration paths rather than duplicating platform-package test matrices or serving as an exhaustive copy-paste catalogue.
* **Cross-boundary suites:** Own cross-process, authentication, contract, resilience, and end-to-end verification (end-to-end tests exercise real processes rather than direct database shortcuts).
* **Adoption suites:** Own source-copy, module-rewrite, regeneration, and container-boundary checks.
* **Falsifiable assertions:** Pair every negative or refusal test with a positive control so an unconditional refusal cannot pass silently; test redaction with realistic secret canaries across error, panic, and unmatched-route paths.
* **Real seams and deterministic waits:** Exercise real transport and database boundaries rather than internal mocks; share disposable containers per integration package with isolated data; synchronize asynchronous states via explicit barriers or state polling rather than fixed sleeps.
* **No silent skips:** Use only registered build tags and verify that every targeted test suite runs without skips or empty selections.

### Mutation review

Use mutation testing to challenge assertions on handwritten platform code. Start with the changed lines. When only tests change, review the affected package. The regular test suites remain authoritative. Keep the mutation report advisory because package tests see only part of a cross-boundary contract.

* Establish a passing baseline and check that the report reached the intended code. Distinguish uncovered code, empty selections, timeouts and tool failures from a tested mutation.
* Replay a survivor against the suite that owns the promise, including dependent packages where appropriate. Add the smallest observable example only if a reachable defect still passes. Verify the original passes and the same mutation fails for the intended reason. Explain equivalent behavior instead of duplicating assertions or suppressing mutations.
* For changes to transaction order, SQL predicates, acknowledgements or defensive copies that the operators miss, introduce one fault in a disposable copy and exercise the real boundary. Keep this evidence separate from automated results.

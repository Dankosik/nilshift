# Contributing to nilshift

[Building a service](../building-a-service.md) · [Product vision](../vision.md) · [Roadmap](../roadmap.md) · [Architecture](../architecture/README.md) · [Decisions](../decisions/README.md)

## Branches and parallel agents

### Start from an explicit base

Keep `main` read-only during development. Fetch `origin/main` and branch there or at an explicit coordinator integration commit. Isolate branch, checkout, ports, container project and test database per writer. Read-only agents may share checkouts.

### Coordinate changes

* Assign each branch, path and file one owner, including shared contracts, bindings, migrations and module files.
* Only owners sync or rebase. Stage your paths and commit locally. Never use shared `git stash` across linked worktrees.
* Check overlap with `origin/main` before validation, PR and merge. Rebase private branches before first push. Merge overlapping base changes into published shared branches to preserve history.

### Integrate and clean up

Report SHA, changed paths, checks and gaps. Push or merge only with explicit authorization. After merge fast-forward clean local `main` and retire the clean merged worktree and branch.

## Implementation and verification

### Design for reuse

One realistic example can justify shared infrastructure. Start with the [product operation](../architecture/README.md#shared-vocabulary) and the next change a developer will make. Show the current caller from setup through the call, error handling, recovery and cleanup. Identify which decision the next product would have to repeat or which failure it could miss.

* Services own rules, permissions, schemas, queries and failure consequences. Explain which guarantees come from the component, workflow or host.
* Keep Layer 1 independent of Layer 2 and unrelated capabilities. Separate reusable workflows from process ownership within Layer 2. Products select shareable reads and limits. Loaders enforce limits and track work after disconnect.
* Reuse packages, Go primitives or mature libraries. Challenge heavy adapters. Preserve ordinary types and direct access. Avoid custom engines and configuration or callbacks that recreate workflows ([ADR 001](../decisions/001-stdlib-foundation.md)).
* Separate one-shot migrations from servers. Retire obsolete code, configuration, tests, CI and docs together ([ADR 003](../decisions/003-distribution.md)).

For a proposed API, compare the smallest change in product code with centralizing the repeated work. Include configuration, callbacks and tests in the comparison. Prefer typed Go inputs, results and errors that show what happened and what the caller can safely do next. Keep simple reads simple.

Before claiming that a capability works in an existing host, verify the operation directly and through that host. Check what happens when the original response is lost, permission changes or shutdown starts during work. Name any remaining dependency on host middleware, configuration or lifecycle. Copied examples verify only that application. Example fixes and verification can stand alone.

### Code, contracts, and documentation rules

* Prefer stdlib, mature libraries and official SDKs. Document missing guarantees before adding glue.
* Express invariants through names, types and falsifiable tests. Allow concise `godoc` comments on packages and exported Go declarations in non-test files; forbid inline, unexported, block and test comments except required tool directives.
* Edit OpenAPI and Protobuf sources only. Regenerate cleanly twice and compare. Preserve applied migrations.
* Define each guarantee once in an ADR or architecture guide. Cover rationale, owner, conditions and recovery. Link there from other guides. Keep ADRs and architecture docs free of code links, symbols, versions and test inventories; user-facing quickstarts and task guides may include concise Go snippets. Update guarantees and boundary tests together.
* Keep lasting principles in the agent instructions, product goals in the vision and open questions in the roadmap. When evidence changes, update the roadmap and describe verified use in the service guide.

### Credential flow checks

CI fails CodeQL clear-text logging and injection findings. Enable credential analysis only here. Model package, type and member. Local paths follow the module. SDK paths stay fixed. Select safe fields at source.

Run `bash dev/codeql/check.sh` with Go, jq and CodeQL CLI bundle on PATH in a disposable checkout. Autobuild can change dependencies. Test model changes in another product copy with a neutral-field leak and safe event. Inspect emitted JSON for missed formatting and container leaks.

### Test design and placement

Assign each invariant to the boundary making the promise. Keep tests only for plausible handwritten defects that would otherwise escape that layer.

* **Platform packages** must pass untagged, Docker-free unit tests in product copies. Never import harnesses or cross-service flows. Only tests may import co-located test helpers in platform subtrees.
* **Examples** demonstrate one user action and its observable guarantee. Keep the product decision visible. Reuse the same contract in deeper checks. Keep a separate test application only for failures that need its own process, privileges, storage history or deployment topology.
* **Cross-boundary suites** verify processes, authentication, contracts and resilience. Exercise real processes end to end without database shortcuts.
* **Adoption suites** verify source copying, module rewriting, regeneration and container boundaries. Run upgrade checks from a Git checkout with the pinned predecessor in its history and tar available. Build the old writer and its migrations from that snapshot. Building both sides from the candidate can hide incompatible changes to stored decisions or migration checksums.
* **Assertions.** Pair every negative or refusal with a positive control. Test redaction with realistic canaries across errors, panics and unmatched routes.
* **Integration.** Use real transports and databases over internal mocks. Share disposable containers per package with isolated data. Synchronize by barriers or polling, never fixed sleeps.
* **Execution.** Use registered tags only. Verify targeted suites run without skips or empty selections.

### Mutation review

Challenge handwritten platform assertions with mutations on changed lines or the affected package for test-only changes. Regular suites remain authoritative. Mutation reports are advisory because package tests see only part of cross-boundary contracts.

* Verify a passing baseline and intended coverage. Separate untested code, empty selections, timeouts and tool failures from tested mutations.
* Replay survivors at the owning boundary including relevant dependents. Add the smallest observable example only for reachable defects still passing. Verify original success and mutation failure for the intended reason. Explain equivalent behavior without duplicate assertions or suppression.
* For transaction order, SQL predicates, acknowledgements or defensive copies missed by operators, inject one fault in a disposable copy. Exercise the real boundary and report separately from automated results.

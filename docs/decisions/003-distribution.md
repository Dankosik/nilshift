# ADR 003 — Products own the source they use

## Decision

Products own one source copy at the repository root, whether they start with nilshift or add it to an existing application. Services share ordinary Go imports. Each binary links only what it uses.

* **Default.** Copy the full platform even for multiple services. Keep unused packages or delete them with their dependencies.
* **Selective copy.** To minimize dependencies and CI, copy selected packages, their required dependencies and tests together.

Include the generator configuration and templates needed to rebuild each adopted contract without access to the donor checkout. Include only necessary deployment templates, schemas and tests. Preserve license notices. Exclude synthetic identities, fault harnesses and nilshift-only fixtures.

The amount of source copied and the amount of infrastructure adopted are separate choices. A product can copy the full platform and call one workflow from its own server. Embedding uses local imports. A separately released public module would require a decision about upgrades, API compatibility, migrations and pending work.

## Independence

Verify new capabilities and recovery in a different product outside the workspace using only platform, guide and brief. Identify remaining product decisions.

* Products own rules, storage contracts, module path, boundaries, topology and shared packages. The platform handles recurring infrastructure.
* Build, test and run independently of nilshift, shared SDKs and coordinated releases. Open only configured dependencies and lifecycles. Unused packages need no credentials, infrastructure or migrations.

## Fix propagation

Fix once per product, test callers and release affected binaries. Port fixes and regression tests selectively across products, respecting local rules and schemas. Evolve reusable components independently in nilshift.

## Generation and compatibility

* Generate only wire bindings with standard tools (OpenAPI for HTTP, Protobuf for RPC and events). Keep assembly, configuration, handlers and business logic editable. Exclude custom project generators, installers, export metadata and auto-updaters.
* Products own compatibility for clients, stored data and pending work ([ADR 007](007-release.md)). Change or remove nilshift packages, layouts, commands and docs without aliases or parallel paths.

# ADR 003 — Products own the source they use

## Decision

Products own nilshift from the first commit. Share **one platform copy at the repository root** through ordinary Go imports. Each binary links only what it needs.

| Adoption scope | When it fits | Product maintains |
| --- | --- | --- |
| Full platform (default) | New products, including monorepos with multiple services. | Keep unused packages for later or delete them with their module dependencies. |
| Selected packages | Standalone products prioritizing fewer dependencies and narrower CI. | Copy required packages and tests. Add others on demand. |

Copy only the deployment templates, schemas, and tests needed for actual operations. Preserve third-party license notices and exclude synthetic test identities, fault harnesses, and fixtures used only to verify nilshift.

## Independence

Test new capabilities in a different product outside the workspace. Give the author only the platform, guide and brief. Exercise the operation and recovery. Identify remaining decisions. Products supply business rules and storage contracts. The platform handles recurring infrastructure.

* Products own their module path, service boundaries, deployment topology, and any product-specific shared packages.
* Each executable opens only configured dependencies, credentials and lifecycles. Unused packages require no infrastructure or migrations.
* Products must build, test, and run independently of the nilshift checkout, a central SDK, or coordinated upstream releases.

## Fix propagation

* **Within one product:** Fix the shared platform package once, test affected callers, and release affected binaries.
* **Across independent products:** Port fixes and regression tests selectively, adapting to local business rules and applied schemas.
* **In nilshift**, develop reusable components for future products while keeping existing copies independent.

## Generation and compatibility

* Generate only wire bindings with standard tools (OpenAPI for HTTP, Protobuf for RPC and events). Keep assembly, configuration, handlers and business logic editable. Exclude custom project generators, installers, export metadata and auto-updaters.
* Products own compatibility for clients, stored data and pending work ([ADR 007](007-release.md)). Change or remove nilshift packages, layouts, commands and docs without aliases or parallel paths.

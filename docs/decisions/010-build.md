# ADR 010 — Single parameterized non-root container build

## Decision

Use one multi-stage Dockerfile per product for all APIs, workers and migrators. Select the target main package at build time.

* Match Go to the module, verify dependencies before offline compilation and disable CGO. Run unprivileged and non-root with the binary as entrypoint and no default arguments.
* Exclude configuration, TLS certificates, secrets and fixtures from build context and images. Mount them read-only at runtime. Embed versioned SQL migrations and schema checks in the matching migrator at build time.

## Consequences

* Supply explicit flags and mounts at launch.
* nilshift builds and smoke-tests representative commands. Image registries, SBOM generation, vulnerability scanning, cryptographic signing, third-party license notices, and deployment rollouts remain the adopting product's and infrastructure owner's responsibility ([ADR 007](007-release.md)).

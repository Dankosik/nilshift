# ADR 010 — Single parameterized non-root container build

## Decision

Parameterize one multi-stage Dockerfile by API, worker or migrator main package. Match module Go, verify dependencies and compile offline without CGO. Run the binary directly as unprivileged non-root with no default arguments.

Exclude settings, TLS certificates, secrets and test fixtures from build context and images. Mount runtime inputs read-only. Preserve embedded assets, including versioned SQL and checks for each migrator.

## Consequences

Launch with explicit flags and mounts. nilshift builds and smoke-tests representative commands. Products and infrastructure own registries, SBOMs, vulnerability scans, signing, license notices and rollout ([ADR 007](007-release.md)).

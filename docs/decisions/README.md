# Architecture decision records

[Building a service](../building-a-service.md) · [Product vision](../vision.md) · [Architecture](../architecture/README.md) · [Technology stack](../technology.md)

ADRs capture durable choices, ownership and reversal triggers. Code and manifests hold implementation and configuration.

* [001 · Go stdlib foundation](001-stdlib-foundation.md) separates independent components (Layer 1) from workflows and runners (Layer 2) so an existing host and the complete stack can reuse the same operations.
* [003 · Source ownership](003-distribution.md) keeps one copy per product, with independent choices about which source to copy and which capabilities to run.
* [004 · Contracts and identity](004-contracts.md) separates OpenAPI HTTP and Protobuf RPC/event generation, user authentication, sessions, mTLS, delegation and replay.
* [005 · Durable delivery](005-delivery-profile.md) uses PostgreSQL, River, NATS JetStream and transactional inboxes for jobs and events. Supersedes provisional ADR 002.
* [006 · Observability](006-observability.md) covers outer probes, redacted logs, HTTP/gRPC OpenTelemetry and optional nonblocking OTLP.
* [007 · Backend handoff](007-release.md) separates infrastructure, requires expansion first and favors forward repair over unsafe rollback.
* [008 · Optional cache](008-cache.md) restricts Valkey and Redis clients to lag-tolerant displays.
* [009 · Repository boundaries](009-repository.md) checks imports and isolates harnesses in portable Go.
* [010 · Container build](010-build.md) uses one parameterized non-root Dockerfile and external configuration and secrets.
* [011 · PostgreSQL ownership](011-postgres.md) isolates service databases and runtime roles, with native transactions and dedicated migration roles and processes.
* [012 · Service runtime](012-runtime.md) sets defaults for configuration, TLS/mTLS, probes, shutdown and bounded waits, and defines lifecycle ownership in an existing host.

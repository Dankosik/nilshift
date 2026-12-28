# Architecture decision records

[Building a service](../building-a-service.md) · [Product vision](../vision.md) · [Architecture](../architecture/README.md) · [Technology stack](../technology.md)

ADRs explain choices, ownership and when to reconsider. See code and manifests for implementation, versions and configuration.

| Decision | Summary |
| --- | --- |
| [001 · Go stdlib foundation](001-stdlib-foundation.md) | Compose independent bricks (Layer 1) in a thin assembly layer (Layer 2) over Go stdlib, mature libraries and official SDKs. Avoid umbrella frameworks and custom engines. |
| [003 · Source ownership](003-distribution.md) | Own one copy per product, link only used components and manage compatibility locally. |
| [004 · Contracts and identity](004-contracts.md) | Generate standard OpenAPI HTTP and Protobuf RPC/event bindings. Separate user auth, sessions, mTLS, delegation and replay checks. |
| [005 · Durable delivery](005-delivery-profile.md) | PostgreSQL, River, NATS JetStream and Transactional Inbox support jobs and events. Supersedes provisional ADR 002. |
| [006 · Observability](006-observability.md) | Use outer probes, source-redacted logs, official HTTP/gRPC OpenTelemetry and optional nonblocking OTLP export. |
| [007 · Backend handoff](007-release.md) | Separate backend and infrastructure. Expand schemas first and repair forward when rollback risks loss. |
| [008 · Optional cache](008-cache.md) | Use Valkey through a Redis client only for non-authoritative displays that tolerate lag. |
| [009 · Repository boundaries](009-repository.md) | Enforce import boundaries and isolate integration harnesses in portable Go. |
| [010 · Container build](010-build.md) | Use one parameterized non-root Dockerfile per product with external configuration and secrets. |
| [011 · PostgreSQL ownership](011-postgres.md) | Isolate service databases and runtime roles. Use native transactions and separate migration processes and roles. |
| [012 · Service runtime](012-runtime.md) | Require strict exact-case YAML, TLS/mTLS defaults, server bricks with outer probes, cooperative signal shutdown and bounded waits. |

# Technology stack

[Building a service](building-a-service.md) · [Product vision](vision.md) · [Architecture](architecture/README.md) · [Decisions](decisions/README.md)

Prefer self-hostable open source, Go stdlib and open protocols. Managed services and thin official SDK adapters must preserve failure and operational semantics. Keep versions, pins and advisories in manifests and automated checks.

These are the choices for the complete stack. An [existing application](building-a-service.md#use-an-existing-server) can keep its HTTP framework. Check the dependencies of the capability you adopt. For example, atomic enqueue requires a compatible PostgreSQL transaction even when the host supplies all HTTP handling.

## Stack summary

| Area | Selection | Why it fits | Reconsider when |
| --- | --- | --- | --- |
| Foundation | Go stdlib (HTTP, structured logs, signals, strict JSON), YAML, `grpc-go` ([ADR 001](decisions/001-stdlib-foundation.md)) | Standard interfaces and fail-closed serving, configuration and shutdown | Streaming gateways or WebSockets outgrow HTTP/gRPC |
| Contracts | OpenAPI (`oapi-codegen`, optional `openapi-typescript` and `openapi-fetch`), Protobuf (`buf`, `protoc-gen-go`, `protoc-gen-go-grpc`) ([ADR 004](decisions/004-contracts.md)) | Shared Go routing and typed Fetch contract. Applications control decoding, pre-parse auth and recovery | Cross-language validation, GraphQL or streaming need dedicated tools |
| Storage | PostgreSQL, `pgx`, SQL, Goose ([ADR 011](decisions/011-postgres.md)) | Native transactions span writes, receipts, inbox and enqueue. Explicit constraints and append-only migrations | Repetitive CRUD warrants transactional `sqlc` or schema drift needs planning |
| Cache | Valkey and direct `go-redis` ([ADR 008](decisions/008-cache.md)) | BSD store, narrow `GET`/`SET`, explicit TLS and retries beyond wrappers | Measured need for pipelines or tracking. Review operator Redis licensing and compatibility separately |
| Jobs and outbox | River OSS on PostgreSQL ([ADR 005](decisions/005-delivery-profile.md)) | Atomic job and state without broker, custom queue or poller | Archival, strict sequencing, narrower grants or multiple transports outweigh shared schema maintenance |
| Messaging | NATS JetStream ([ADR 005](decisions/005-delivery-profile.md)) | Lightweight self-hosted file-backed limits streams, independent ACKs and deduplication windows | Kafka and CDC for existing streams or partitioned replay, RabbitMQ for AMQP, Temporal for long orchestrations |
| Identity | OIDC discovery and asymmetric verification (`coreos/go-oidc`, `go-jose`), single-audience RFC 9068, browser BFF with PKCE and PostgreSQL sessions, RFC 8693, workload mTLS | Separate trust boundaries. Browsers require [session-specific logout](decisions/004-contracts.md#browser-sessions-and-delegation-failures). Delegation requires the [exchange and claim profile](architecture/delegated-portals.md#limit-the-exchange-at-the-issuer). Running replicas retain sessions during outages. Bound API signing key age | Opaque tokens, browser OAuth relay or SPIFFE/service mesh change trust |
| SaaS | Official SDK or protocol adapters for mail (API or mandatory-TLS SMTP) and payment inquiry | Isolate providers without custom engines | Volume or failure semantics need a dedicated brokered service |
| Observability | Structured logs and OpenTelemetry (`otelhttp`, `otelgrpc`, OTLP/HTTP) → Collector → Prometheus, VictoriaLogs, Tempo, Grafana, Alertmanager ([ADR 006](decisions/006-observability.md)) | Standalone probes and redacted stdout, bounded views, interchangeable backends | VictoriaMetrics/`vmalert` for retention or cardinality, Loki for object storage, alternative dashboards and tracing for AGPL constraints |
| Recovery and delivery | `pgBackRest` PostgreSQL PITR, JetStream snapshots and one multi-stage build ([ADR 010](decisions/010-build.md)) | Encrypted off-host recovery, immutable non-root images and external secrets/configuration without mandated cloud or orchestrator | Managed storage or brokers verify equivalent isolated restores |

## Delivery and observability trade-offs

* Commit obligations atomically in PostgreSQL first. Separate broker writes risk lost or phantom events on crash. In-process queues lose work on restart.
* Use standard OpenTelemetry HTTP and gRPC views with bounded cardinality. Redact structured logs at source. Preserve domain fields while excluding raw paths, secrets and unbounded labels.
* Keep optional caches outside authorization and write correctness. Route-wide breakers must preserve local replay during downstream outages.

## Licensing posture

nilshift uses the [MIT license](../LICENSE). Inventory all shipped and operated components per release, including transitive Go modules, base layers, databases, brokers and observability tools.

* Distributing binaries linked to MPL-2.0 modules such as River OSS requires notices and access to covered source and modifications.
* Assess AGPLv3 and source-available obligations before self-hosting Grafana, Loki, Tempo or Redis. Consider Apache-2.0 or BSD alternatives where restricted.

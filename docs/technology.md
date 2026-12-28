# Technology stack

[Building a service](building-a-service.md) · [Product vision](vision.md) · [Architecture](architecture/README.md) · [Decisions](decisions/README.md)

This register explains choices and when to revisit them. Keep versions, pins and advisories in manifests and automated vulnerability checks.

Prefer self-hostable open source, Go stdlib and open protocols. Use managed services or thin official SDK adapters where they preserve failure and operational semantics.

## Stack summary

| Area | Selection | Why it fits | Reconsider when |
| --- | --- | --- | --- |
| Service foundation | Go stdlib (HTTP, structured logging, signal contexts, strict JSON), YAML, `grpc-go` ([ADR 001](decisions/001-stdlib-foundation.md)) | Fail-closed bricks standardize serving, configuration and shutdown through ordinary Go interfaces. | Bidirectional streaming gateways, WebSockets or other protocols outgrow HTTP/gRPC primitives. |
| Contracts & generation | OpenAPI (`oapi-codegen` server bindings, optional `openapi-typescript` and `openapi-fetch` client), Protobuf (`buf`, `protoc-gen-go`, `protoc-gen-go-grpc`) ([ADR 004](decisions/004-contracts.md)) | One HTTP contract for Go routing and typed Fetch requests. Applications retain control of strict decoding, pre-parse auth and recovery. | Cross-language runtime validation or GraphQL/streaming APIs justify dedicated tooling. |
| Relational storage | PostgreSQL + native `pgx` + handwritten SQL + Goose ([ADR 011](decisions/011-postgres.md)) | Native transactions span writes, receipts, inbox and job enqueue. SQL constraints and append-only migrations stay explicit. | Repetitive CRUD warrants transaction-bound `sqlc` or fleet schema drift warrants a planner. |
| Optional cache | Valkey + direct `go-redis` ([ADR 008](decisions/008-cache.md)) | BSD-licensed key-value store with narrow `GET`/`SET` surface and explicit TLS/retry controls lacking in framework wrappers. | Measured pipelining/client-side tracking justifies another client, or operator-supplied Redis requires separate license/compatibility review. |
| Local durable jobs & outbox | River OSS on PostgreSQL ([ADR 005](decisions/005-delivery-profile.md)) | Commit jobs with business state without a local broker or custom queue and poller. | Archival, strict per-entity sequencing, narrower grants or multi-transport routing outweigh shared schema maintenance. |
| Cross-service messaging | NATS JetStream ([ADR 005](decisions/005-delivery-profile.md)) | Lightweight self-hostable broker with file-backed limit streams, explicit consumer ACKs, and deduplication windows for independent subscribers. | Log-scale partitioned replay or existing streaming infrastructure points to Kafka + CDC, AMQP requirements point to RabbitMQ, or long-running orchestrated workflows point to Temporal. |
| Identity & trust | OIDC Discovery and asymmetric verification (`coreos/go-oidc`, `go-jose`), single-audience RFC 9068 access tokens, browser BFF with PKCE and PostgreSQL session handles, RFC 8693 token exchange, workload mTLS | Browser sessions, API access tokens, user delegation and service identity have separate trust boundaries. Browser providers must support [session-specific logout](decisions/004-contracts.md#browser-sessions-and-delegation-failures). Running replicas can serve established sessions during provider outages. API verification limits the age of cached signing keys. Delegated calls require a provider supporting the [exchange and claim profile](architecture/delegated-portals.md#limit-the-exchange-at-the-issuer). | Opaque API tokens, browser-initiated downstream OAuth token relaying, or an existing SPIFFE/service-mesh identity plane changes the trust boundary. |
| External SaaS adapters | Thin adapters over official SDKs or standard protocols (transactional email via official API SDK or mandatory-TLS SMTP, payment gateway inquiry patterns) | Keeps provider calls isolated behind narrow boundaries without maintaining hand-rolled HTTP/protocol engines. | Provider failure semantics or volume require a dedicated brokered integration service. |
| Observability | Standard structured logging + OpenTelemetry (`otelhttp`, `otelgrpc`, OTLP/HTTP) → Collector → Prometheus, VictoriaLogs, Tempo, Grafana, Alertmanager ([ADR 006](decisions/006-observability.md)) | Vendor-neutral standard instrumentation with safe defaults (outer probes + source-redacted stdout logs without external servers), bounded-cardinality views, and pluggable operator backends. | Retention/cardinality points to VictoriaMetrics/`vmalert`, object-store log retention points to Loki, or AGPL restrictions require non-AGPL visualization and tracing stores. |
| Backups & delivery | `pgBackRest` (PostgreSQL PITR), JetStream DR snapshots, single multi-stage container build ([ADR 010](decisions/010-build.md)) | Encrypted off-host recovery and immutable non-root images with externalized config and secrets; no mandatory cloud or orchestrator. | Platform-managed storage/brokers provide equivalent isolated restore verification. |

## Delivery and observability trade-offs

* Commit obligations atomically in PostgreSQL first. Separate broker writes risk lost or phantom events on crash. In-process queues lose work on restart.
* Use standard OpenTelemetry HTTP and gRPC views with bounded cardinality. Redact structured logs at source. Preserve domain fields while excluding raw paths, secrets and unbounded labels.
* Keep optional caches outside authorization and write correctness. Route-wide breakers must preserve local replay during downstream outages.

## Licensing posture

nilshift uses the [MIT license](../LICENSE). Products must also account for the licenses of every Go module, database, broker, and observability tool they ship or operate.

* **MPL-2.0 (River OSS):** Distributing binaries linked with covered modules requires preserving notices and providing access to covered source and modifications.
* **AGPLv3 / source-available options (e.g. Grafana, Loki, Tempo, Redis):** Operators must evaluate self-hosted deployment and compliance obligations before adopting them; Apache-2.0 or BSD alternatives exist where AGPL is restricted.
* **Audit per product release:** Inventory transitive Go modules, container base layers, and operated infrastructure whenever releasing a product.

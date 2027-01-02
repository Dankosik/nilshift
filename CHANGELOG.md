# Changelog

All notable changes to nilshift are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/). nilshift uses copy-and-own distribution ([ADR 003](docs/decisions/003-distribution.md)): products own their copied source and port relevant fixes or capabilities selectively rather than taking breaking module upgrades.

## [0.1.0-beta.1] — Pre-release

First public beta baseline of the nilshift composable Go backend platform.

### Beta status and copy-and-own stability

- **What `v0.1.0-beta.1` guarantees:**
  - Verified fail-closed invariants across HTTP/gRPC serving, strict YAML and secret-file loading, OIDC/JWKS identity verification, least-privilege PostgreSQL pools, commit-vs-unknown outcome classification, and bounded reverse-order shutdown.
  - Machine-checked Layer 1 / Layer 2 boundaries (`dev/checkboundaries`) with zero unused driver linkage — binaries link only the packages they import and need no credentials or infrastructure for unused capabilities.
  - Package and exported `godoc` caller contracts across `internal/platform/...`.
  - Isolated verification suite in `tests/go.mod`, keeping root `go.mod` free of test-only harness dependencies.
  - End-to-end upgrade, mixed-release, recovery, and existing-host (Kratos) verification coverage.
- **What may still evolve before `1.0`:**
  - Layer 2 runner and command ergonomics, package helper APIs, documentation layout, and additional thin SaaS or storage adapters.
  - Products own compatibility for their own clients, schemas, and pending work ([ADR 003](docs/decisions/003-distribution.md)); future beta releases document behavioral and API changes here for selective porting.

### Added

- **18 platform capability domains under `internal/platform/`:**
  - **Runtime & telemetry:** `service` (strict YAML/secret loading, listener and bounds validation, signal entry points), `proc` (resource scope, readiness, bounded drain, reverse-order cleanup), and `telemetry` (OTLP/HTTPS traces and metrics with TLS 1.3 and Go runtime observers).
  - **HTTP & identity:** `web` (TLS 1.3 HTTP server, `/livez` and `/readyz`, strict JSON decoding, RFC 9457 problem JSON, managed runners) and `identity` (OIDC discovery, JWKS caching, RFC 9068 Bearer verification, browser BFF sessions with PKCE).
  - **PostgreSQL, replay & lists:** `postgres` (least-privilege `pgx` pools, Goose migrations, write budgets, commit outcome classification), `idempotency` (receipt storage, typed/explicit receipt and history commands, HTTP adapters), and `pagination` (scope-bound cursor pagination).
  - **Cache, files & exports:** `cache` (bounded local shared read views and Valkey/Redis clients), `files` (S3-compatible private attachment reservations, authorized transfers, and expiry cleanup), and `exports` (bounded async export commands, migrations, and workers).
  - **RPC & delegation:** `rpc` (unary mTLS gRPC servers, bounded peer clients, workload authorization, and RFC 8693 user token exchange).
  - **Workers, jobs & mail:** `worker` (managed PostgreSQL worker lifecycles and readiness), `jobs` (River transactional enqueue, startup retained-kind and privilege checks, local completion reconciliation, and completed-job pruning), and `mail` (transactional email enqueue, versioned templates, Resend API and mandatory-TLS SMTP workers).
  - **Messaging, webhooks & payments:** `messaging` (transactional outbox, JetStream relay, and deduplicating inbox consumers), `webhook` (verified transactional webhook intake with Svix, Stripe, and Resend support), and `payments` (Stripe settlement inquiry, reconciliation, and optional event publication).
- **Fail-closed local development stack (`deploy/dev/`):** two-command loopback harness (`bash deploy/dev/setup.sh`) provisioning ephemeral TLS 1.3 certificates, SCRAM-SHA-256 credentials, PostgreSQL 18 with least-privilege roles matching `deploy/postgres.sql`, and an optional mTLS NATS JetStream broker.
- **Modular quickstart and task guides:** [`docs/quickstart.md`](docs/quickstart.md) and focused guides under `docs/guides/` covering HTTP and auth, PostgreSQL and idempotency, jobs and mail, messaging and webhooks, RPC and delegation, existing hosts, and files, exports, and cache.
- **Five runnable reference examples (`examples/`):** public shipping quotes (`examples/http`), lost-reply invitation recovery across Go and HTTP (`examples/invitations`), local River job worker with transactional completion (`examples/worker`), mTLS unary gRPC peer authorization (`examples/rpc`), and JetStream redelivery deduplication (`examples/audit`).
- **Delivery, migration, and observability baselines:** multi-stage distroless `build/Dockerfile`, `dev/migrations.sh` linting and schema checks, `deploy/` SQL provisioning and retention scripts, Prometheus rules with `promtool` tests, and Grafana diagnostics dashboards.

### Changed

- **Reorganized `internal/platform/` into 18 domain roots:** grouped formerly flat platform packages under clear domain roots while keeping internal shared plumbing under `internal/platform/internal/` and enforcing Layer 1 / Layer 2 import rules via `dev/checkboundaries`.
- **Isolated `tests/go.mod`:** moved nilshift's cross-service, adoption, contract, diagnostics, and fault-injection suites (along with test-only dependencies) into a separate Go module under `tests/` so new repositories can delete `tests/` cleanly on Day 0.
- **Added `godoc` across `internal/platform/...`:** documented package contracts and exported declarations on all non-test platform packages while keeping inline, unexported, block, and test comments disallowed by `dev/checkboundaries`.
- **Product auto-discovery in `dev/generate`:** updated OpenAPI (`oapi-codegen` with protected Bearer template) and Protobuf (`buf`) generation and drift verification to discover product contracts automatically in copied repositories.

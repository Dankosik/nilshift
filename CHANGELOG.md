# Changelog

All notable changes to nilshift are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/). nilshift uses copy-and-own distribution ([ADR 003](docs/decisions/003-distribution.md)): products own their copied source and port relevant fixes or capabilities selectively rather than taking breaking module upgrades.

## [0.1.0-beta.1] — 2027-01-02

First public beta baseline of the nilshift composable Go backend platform.

### Beta status and copy-and-own stability

- **What `v0.1.0-beta.1` guarantees:**
  - Verified fail-closed invariants across HTTP/gRPC serving, strict YAML and secret-file loading (with recursive embedded config validation), OIDC/JWKS identity verification, least-privilege PostgreSQL pools, commit-vs-unknown outcome classification, and bounded reverse-order shutdown.
  - Machine-checked Layer 1 / Layer 2 boundaries and `dir == package` naming alignment across all 128 platform packages (`dev/checkboundaries`), with zero unused driver linkage — binaries link only the packages they import and need no credentials or infrastructure for unused capabilities.
  - Package and exported `godoc` caller contracts across `internal/platform/...`.
  - Isolated verification suite in `tests/go.mod` and Day-0 template resilience (`justfile`, `dev/checknoskip`, `.dockerignore`, verified by `TestTemplateDay0`), keeping root `go.mod` free of test-only harness dependencies.
  - End-to-end upgrade, mixed-release, recovery, and existing-host (Kratos) verification coverage.
- **What may still evolve before `1.0`:**
  - Layer 2 runner and command ergonomics, package helper APIs, documentation layout, and additional thin SaaS or storage adapters (for example, `payments/stripe/*` is a test-mode-only reference profile enforcing `rk_test_` keys and `LiveMode == false`).
  - Products own compatibility for their own clients, schemas, and pending work ([ADR 003](docs/decisions/003-distribution.md)); future beta releases document behavioral and API changes here for selective porting.

### Added

- **18 platform capability domains under `internal/platform/`:**
  - **Runtime & telemetry:** `service` (strict YAML/secret loading with recursive embedded `ValidateConfig`, listener and bounds validation, signal entry points), `proc` (resource scope, readiness, bounded drain, reverse-order cleanup), and `telemetry` (OTLP/HTTPS traces and metrics with TLS 1.3 and Go runtime observers).
  - **HTTP & identity:** `web` (TLS 1.3 HTTP/1.1 server, `/livez` and `/readyz`, strict JSON decoding, RFC 9457 problem JSON including redacted field-level `web.FieldError` / `web.WriteValidationProblem`, unified Layer 2 runners with `ConfigFile`, `managedhttp.RunPublicHTTPS`, `pgapi.RunPublicHTTPS`/`RunPublicHTTPSPrepared`, generic `bearerhttp.Run[C]`, `PublicGETs`, `SignedPOSTs`, `web.WithMiddleware`, and `browserapi` with `Options.Writes`, optional `Site.CheckSchema`, and live `*proc.Scope` + `*proc.Resources` in `browserapi.Local`) and `identity` (OIDC discovery, JWKS caching, RFC 9068 Bearer verification, browser BFF sessions with PKCE).
  - **PostgreSQL, replay & lists:** `postgres` (least-privilege `pgx` pools, Goose migrations, write budgets, commit outcome classification, table- and column-level `TableAccess` + `migrate.TablePrivileges`), `idempotency` (receipt storage, typed/explicit receipt and history commands, HTTP adapters), and `pagination` (scope-bound cursor pagination).
  - **Cache, files & exports:** `cache` (bounded local shared read views and Valkey/Redis clients), `files` (S3-compatible private attachment reservations, authorized transfers, and expiry cleanup), and `exports` (bounded async export commands, migrations, and workers).
  - **RPC & delegation:** `rpc` (unary mTLS gRPC servers with unified `Options.ConfigFile` in `pgpeer` and `delegatedrpc`, bounded peer clients, workload authorization, RFC 8693 user token exchange, and standalone `portal.Config` + `Portal.Main()`).
  - **Workers, jobs & mail:** `worker` (managed PostgreSQL worker lifecycles and readiness), `jobs` (River transactional enqueue, startup retained-kind and privilege checks, local completion reconciliation, and completed-job pruning), and `mail` (transactional email enqueue, versioned templates, Resend API and mandatory-TLS SMTP workers).
  - **Messaging, webhooks & payments:** `messaging` (transactional outbox, JetStream relay, and deduplicating inbox consumers with generic `runner.Subscriber[C]{ConfigFile: ...}.Main()` receiving `*pgxpool.Pool` and `*proc.Scope`), `webhook` (verified transactional webhook intake with Svix, Stripe, and Resend support), and `payments` (generic single-charge settlement workflow plus a test-mode-only Stripe reference profile).
- **Fail-closed local development stack (`deploy/dev/` + `dev/localoidc`):** loopback harness (`bash deploy/dev/setup.sh`, `seed-invitations`, and `oidc`) provisioning ephemeral TLS 1.3 certificates (with automatic 24h expiry renewal and port/project overrides), SCRAM-SHA-256 credentials, PostgreSQL 18 with least-privilege roles matching `deploy/postgres.sql`, an optional mTLS NATS JetStream broker, and a loopback TLS 1.3 RFC 9068 dev OIDC issuer (`dev/localoidc`) with runnable local `examples/invitations` setup.
- **Modular quickstart and task guides:** [`docs/quickstart.md`](docs/quickstart.md) and focused guides under `docs/guides/` covering HTTP and auth, PostgreSQL and idempotency, jobs and mail, messaging and webhooks, RPC and delegation, existing hosts, and files, exports, and cache.
- **Five runnable reference examples (`examples/`):** public shipping quotes (`examples/http`), lost-reply invitation recovery across Go and HTTP (`examples/invitations`), local River job worker with transactional completion (`examples/worker`), mTLS unary gRPC peer authorization (`examples/rpc`), and JetStream redelivery deduplication (`examples/audit`).
- **Delivery, migration, and observability baselines:** multi-stage distroless `build/Dockerfile`, reference PaaS env-to-files entrypoint (`deploy/entrypoint-env.sh`), `dev/migrations.sh` linting and platform snapshots (`receipts`, `sessions`, `inbox`, `jobs-worker`, `jobs-app`, `mail-app`, `mail-worker`, `mail-status`, `mail-resend-delivery`, `webhooks`, `exports`), `deploy/` SQL provisioning and retention scripts (with database-agnostic `deploy/webhook-operator.sql`), 4-platform `mise.lock` (`linux-x64`, `linux-arm64`, `macos-x64`, `macos-arm64`), Prometheus rules with `promtool` tests, and Grafana diagnostics dashboards.

### Changed

- **Reorganized `internal/platform/` into 18 domain roots with aligned `dir == package` naming:** grouped formerly flat platform packages under clear domain roots, aligned all 128 package directories with their declared Go package names, kept internal shared plumbing under `internal/platform/internal/`, and enforced Layer 1 / Layer 2 import and naming rules via `dev/checkboundaries`.
- **Isolated `tests/go.mod` and Day-0 template resilience:** moved nilshift's cross-service, adoption, contract, diagnostics, and fault-injection suites (along with test-only dependencies) into a separate Go module under `tests/` and hardened `justfile`, `dev/checknoskip`, `.dockerignore`, and `dev/checkboundaries` so new repositories can delete `tests/` and `examples/` cleanly on Day 0.
- **Added `godoc` across `internal/platform/...`:** documented package contracts and exported declarations on all non-test platform packages while keeping inline, unexported, block, and test comments disallowed by `dev/checkboundaries`.
- **Product auto-discovery in `dev/generate`:** updated OpenAPI (`oapi-codegen` with protected Bearer template mapping `format: email` to `string`) and Protobuf (`buf`) generation and drift verification to discover product contracts automatically in copied repositories.

![nilshift](docs/assets/nilshift.svg)

[![Go version](https://img.shields.io/github/go-mod/go-version/Dankosik/nilshift?label=&logo=go&logoColor=white&labelColor=344257&color=087dbb)](go.mod) [![Pull request checks](https://img.shields.io/github/actions/workflow/status/Dankosik/nilshift/ci.yml?event=pull_request&logo=github&label=PR%20checks&labelColor=344257)](https://github.com/Dankosik/nilshift/actions/workflows/ci.yml?query=event%3Apull_request) [![Integration on main](https://img.shields.io/github/actions/workflow/status/Dankosik/nilshift/integration.yml?branch=main&logo=githubactions&logoColor=white&label=integration&labelColor=344257)](https://github.com/Dankosik/nilshift/actions/workflows/integration.yml?query=branch%3Amain) [![License](https://img.shields.io/github/license/Dankosik/nilshift?label=license&labelColor=344257&color=087f71)](LICENSE)

# Your first commit should be a feature

**nilshift is a composable, copy-and-own backend platform for Go** (`v0.1.0-beta.1`). Start a new service with the full stack or adopt individual capabilities inside an existing application. Every layer uses standard Go types, enforces fail-closed defaults, and links zero bytes for unused drivers or infrastructure.

[Create a repository](https://github.com/Dankosik/nilshift/generate) · [Quickstart](docs/quickstart.md) · [Build a service](docs/building-a-service.md) · [Architecture](docs/architecture/README.md) · [Changelog](CHANGELOG.md)

## Two ways to start

### 1. Start a new repository from the template

Click [Create a repository](https://github.com/Dankosik/nilshift/generate), clone your new repo, and run this Day-0 checklist before your first feature commit:

1. **Rename the Go module** and remove nilshift's template-only suites and files:

   ```sh
   MODULE="github.com/acme/billing"
   go mod edit -module="${MODULE}"
   rm -rf tests examples .github/CODEOWNERS .github/workflows .github/ISSUE_TEMPLATE .github/pull_request_template.md
   git grep -lz 'example.com/backend' | xargs -0 perl -pi -e "s|example\\.com/backend|${MODULE}|g"
   ```

   - Trim `buf.yaml` down to `internal/platform/messaging/event/api` (plus your own proto modules), replace `AGENTS.md` with your product's agent instructions, and run `go mod tidy`.
   - `tests/` lives in its own `tests/go.mod`, so the root `go.mod` carries zero test-harness dependencies. Once `tests/` and `examples/` are removed, `just test`, `just boundaries`, `just check-migrations`, and `just build-linux` work directly.
   - `dev/checkboundaries` enforces Layer 1 / Layer 2 boundaries across the repository and restricts handwritten Go comments only inside `internal/platform/` and `dev/`, so product packages and tests may use ordinary comments freely.

2. **Optionally trim unused platform domains:**

   - Each binary already links zero bytes for unimported packages. If you also want a smaller `go.mod`, delete any unused `internal/platform/<domain>` directory (for example, `payments`, `messaging`, `rpc`, `files`, `exports`, `cache`, or `mail` for a plain REST + PostgreSQL service) and run `go mod tidy`.

3. **Wire build and developer tooling to your services:**

   - Update `ARG TARGET` in `build/Dockerfile` to your service binary path (`.dockerignore` includes product Go/SQL/template sources automatically regardless of top-level directory).
   - Keep `dev/generate/` (OpenAPI and Protobuf contract generation with product auto-discovery via `just generate`), `dev/migrations.sh` (migration linting and platform SQL snapshots), `dev/localoidc/` (optional loopback dev OIDC issuer), and `deploy/postgres.sql` (least-privilege PostgreSQL role provisioning).

Next, follow the [Quickstart](docs/quickstart.md) or boot the local TLS PostgreSQL stack in [`deploy/dev/`](deploy/dev/README.md).

### 2. Adopt into an existing Go application

1. **Copy `internal/platform` once** under your repository's module path — either the full platform or a selective capability subset with its tests ([ADR 003](docs/decisions/003-distribution.md)). Each binary links only what it imports; stateless HTTP needs no database, cache, or broker driver or credentials.
2. **Keep your existing HTTP or gRPC framework.** Write each [product operation](docs/building-a-service.md#define-the-operation-first) as an ordinary Go method accepting an explicit verified identity, a separate request key, and typed input. Call it directly from your routes or mount a protected `net/http` branch — both paths have been exercised with Kratos ([Existing hosts](docs/guides/existing-hosts.md), [Use an existing server](docs/building-a-service.md#use-an-existing-server)).

Want to see the platform in action first? Run the five reference [examples](examples/README.md): [quote shipping](examples/README.md#quote-shipping) (Go only), [retry an invitation](examples/README.md#retry-an-invitation) after a lost reply (PostgreSQL + River enqueue), [release an inventory hold](examples/README.md#release-an-inventory-hold) (local River worker with commit reconciliation), [quote over mutual TLS gRPC](examples/README.md#quote-over-mutual-tls-grpc) (Go only), and [receive an event twice](examples/README.md#receive-an-event-twice) in a separate audit consumer (JetStream + inbox).

## Platform map

`internal/platform/` is organized into 18 capability domains across two layers: Layer 1 provides independent fail-closed components and never imports Layer 2; Layer 2 composes reusable workflows and managed runners.

| Area | `internal/platform/` domains | What they cover | Guide |
| --- | --- | --- | --- |
| Core runtime & telemetry | `service`, `proc`, `telemetry` | Strict YAML & secret files, bounds, reverse-order cleanup, redacted `slog`, OTLP/HTTPS traces & metrics | [Quickstart](docs/quickstart.md) |
| HTTP & identity | `web`, `identity` | TLS 1.3 HTTP server, `/livez` & `/readyz`, strict JSON, RFC 9457, OIDC/JWKS RFC 9068 Bearer & browser BFF | [HTTP & auth](docs/guides/http-and-auth.md) |
| PostgreSQL, replay & lists | `postgres`, `idempotency`, `pagination` | Least-privilege `pgx` pools, commit classification, receipt & history commands, cursor pagination | [Postgres & idempotency](docs/guides/postgres-and-idempotency.md) |
| Cache, files & exports | `cache`, `files`, `exports` | Bounded shared read views & Valkey/Redis, S3 private attachment flow & cleanup, bounded async exports | [Files, exports & cache](docs/guides/files-exports-and-cache.md) |
| RPC & delegation | `rpc` | Unary mTLS gRPC servers & bounded peer clients, workload auth, RFC 8693 user delegation | [RPC & delegation](docs/guides/rpc-and-delegation.md) |
| Workers, jobs & mail | `worker`, `jobs`, `mail` | Managed worker lifecycles, River transactional enqueue/completion/pruning, Resend API & mandatory-TLS SMTP | [Jobs & mail](docs/guides/jobs-and-mail.md) |
| Messaging, webhooks & payments | `messaging`, `webhook`, `payments` | Transactional outbox, JetStream relay & deduplicating inbox, Svix/Stripe/Resend webhook intake, single-charge settlement & test-mode Stripe reference profile | [Messaging & webhooks](docs/guides/messaging-and-webhooks.md) |

Every platform package documents its caller contracts directly via `godoc`:

```sh
go list ./internal/platform/...
go doc ./internal/platform/web
go doc ./internal/platform/idempotency/command
```

## Architecture at a glance

```mermaid
flowchart LR
  Client["HTTP / gRPC / Broker"] --> Edge["Layer 2 Runners & Transport Edge (bearerapi, browserapi, pgpeer, jobs, inbox/runner)"]
  Edge --> Op["Product Operation (plain Go method: ctx, actor, key, input)"]
  Op --> L1["Layer 1 Components (postgres, idempotency, jobs/enqueue, outbox, web, rpc/peer)"]
  Host["Existing Host (for example Kratos)"] -. "direct call or mounted net/http" .-> Op
```

**When nilshift fits:** backends that need recoverable keyed writes, atomic state + River job/outbox commits, strict OIDC/mTLS boundaries, least-privilege PostgreSQL roles, and safe rolling upgrades without framework lock-in.

**When plain `net/http` is enough:** throwaway prototypes, WebSocket/streaming gateways, or services that do not need strict configuration files, transactional recovery, or least-privilege multi-role PostgreSQL.

## Design posture

- **Strict YAML and secret files (not environment variables).** Configuration is decoded strictly from mounted regular YAML files (exact-case keys; unknown, duplicate, and merge keys are rejected) and credentials are read from regular secret files replaced atomically. Ambient `PG*` and `OTEL_EXPORTER_OTLP_*` variables are rejected by default. On PaaS platforms that supply settings via environment variables (Cloud Run, Fly.io, Render, Railway), adapt the reference [`deploy/entrypoint-env.sh`](deploy/entrypoint-env.sh) script to render `0600` config and secret files before `exec`ing `/app` (requires a runtime base image with `bash`, or a small Go wrapper for the distroless `build/Dockerfile`).
- **Fail-closed local development.** Local development matches production transport and role posture instead of disabling TLS or auth. [`deploy/dev/`](deploy/dev/README.md) starts a loopback TLS 1.3 + SCRAM-SHA-256 PostgreSQL 18 instance (and optional mTLS NATS JetStream broker) with least-privilege roles matching [`deploy/postgres.sql`](deploy/postgres.sql), paired with `bash deploy/dev/setup.sh oidc` (`dev/localoidc`) for local RFC 9068 Bearer tokens.
- **Copy-and-own beta stability (`v0.1.0-beta.1`).** Products own their copy of the source ([ADR 003](docs/decisions/003-distribution.md)); nilshift is not imported as an external versioned module. While in `0.1.0-beta.*`, package ergonomics, helpers, and guides may still evolve before `1.0`. Review [`CHANGELOG.md`](CHANGELOG.md) to port fixes selectively.

## Verify the checkout

Install the pinned toolchain from `mise.toml` first, install the Go code generators, and then run the verification gates:

```sh
mise install            # install pinned Go, just, buf, and linters from mise.toml
just tools              # install pinned oapi-codegen and protoc plugins into .tools/bin
just check              # unit tests (-race), boundaries, migrations, codegen, linters, Linux build (no Docker)
just test-integration   # integration, recovery, and end-to-end suites (requires Docker)
```

With `mise` shims, prefix integration commands with `mise exec --` to preserve pinned tools outside the checkout, for example `mise exec -- just test-integration-shard integration-other`.

## Further reading

- [Quickstart](docs/quickstart.md) · [Building a service](docs/building-a-service.md) · [Existing hosts](docs/guides/existing-hosts.md) · [Local dev stack](deploy/dev/README.md) · [Examples](examples/README.md)
- [Product vision](docs/vision.md) · [Architecture](docs/architecture/README.md) · [Roadmap](docs/roadmap.md) · [Technology stack](docs/technology.md) · [Architecture decisions](docs/decisions/README.md) · [Distributed systems patterns](docs/patterns/README.md)
- [Operations and recovery](docs/operations/README.md) · [Security](SECURITY.md) · [Contributing](CONTRIBUTING.md) · [Changelog](CHANGELOG.md) · [MIT license](LICENSE)

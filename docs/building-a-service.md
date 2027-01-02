# Building a service

[Quickstart](quickstart.md) · [Product vision](vision.md) · [Architecture](architecture/README.md) · [Technology stack](technology.md) · [Decisions](decisions/README.md)

Give your coding agent this guide, the platform copy, and one user action. Specify permissions, atomic changes, lost-reply recovery, and what the user must be able to do after success. Start with one method in an importable product package—independently of how it will be hosted:

* **Direct Go call.** Assemble only the dependencies the method needs. Pass caller context, verified identity for protected actions, a separate key for recoverable writes, and typed input—no server required.
* **New service.** Copy the platform once per product ([ADR 003](decisions/003-distribution.md)), select only the capabilities you need, and run the smallest runner that checks dependencies at startup and drains cleanly at shutdown.
* **Existing application.** [Keep your server](#use-an-existing-server) and mount a protected handler or call product methods directly; if a host transaction is already open, [join it](#choose-the-transaction-boundary).

## Define the operation first

Ask what the caller must recover if the first reply is lost and a later edit has already committed. Current state tells you what to display today; only retained evidence proves an earlier decision.

| What the caller needs | Where to start |
| --- | --- |
| Public read without database (such as opening hours) | Plain handler on `web/httpapi` or `web/managedhttp` ([HTTP and auth](guides/http-and-auth.md#assemble-an-executable-and-choose-a-server-profile)) |
| Current authorized data | Bounded read via `postgres.Operation.Read` ([Transaction boundary](guides/postgres-and-idempotency.md#choose-the-transaction-boundary)) |
| Atomic change without key replay | `postgres.Operation.Update` with a plan to reconcile uncertain commits ([PostgreSQL](guides/postgres-and-idempotency.md#choose-the-transaction-boundary)) |
| Decision already preserved in business history | Business-history command via `command.RunHistory` ([Recover by key](guides/postgres-and-idempotency.md#business-history-commands-commandrunhistory)) |
| Predictable JSON response with reconstructible intent | Typed receipt via `command.JSON` ([Quickstart](quickstart.md#step-3-anatomy-of-a-nilshift-product-operation), [Standard receipts](guides/postgres-and-idempotency.md#standard-receipts-typed-and-explicit)) |
| Custom receipt preparation, comparison order, or legacy formats | Explicit receipt via `command.Run` and `command.Op` ([Standard receipts](guides/postgres-and-idempotency.md#standard-receipts-typed-and-explicit)) |
| One step inside a larger host write | Stage changes in the host's `pgx.Tx` ([Existing hosts](guides/existing-hosts.md#3-serve-http-grpc-or-join-a-host-transaction)) |

Keep product packages free of HTTP and generated wire types: verify credentials at the caller boundary, pass a verified product principal explicitly, separate `Idempotency-Key` from typed input, commit mandatory effects atomically, and recheck access on reads, writes, and replay. Explore working code in [Quickstart](quickstart.md), [`examples/`](../examples/README.md), and `go doc ./internal/platform/...`.

## Platform adoption and capability routing

Copy the platform once at the product root under your product module path ([ADR 003](decisions/003-distribution.md)); unused packages link zero bytes and require no credentials or infrastructure. Discover packages with `go list -f '{{.ImportPath}} {{.Name}}' ./internal/platform/...` and route to the focused task guide for each capability:

| Capability | Guide |
| --- | --- |
| HTTP runners, OpenAPI generation, Bearer APIs, browser BFF sessions, rate limits, strict YAML, OTLP/redaction, TypeScript client | [HTTP, OpenAPI, and Authentication](guides/http-and-auth.md) |
| Provisioning, Goose/Squawk migrations, readiness checks, transactions, history/receipt commands, optimistic edits, upgrade rehearsals | [PostgreSQL and Idempotency](guides/postgres-and-idempotency.md) |
| Local River jobs, worker registries, shared maintenance plans, operator pruning, SMTP and Resend transactional email | [Background Jobs and Email](guides/jobs-and-mail.md) |
| Outbox/inbox JetStream events, signed webhooks, payment settlement, fail-closed outbound HTTPS providers | [Messaging, Webhooks, and Payments](guides/messaging-and-webhooks.md) |
| Workload mTLS unary gRPC servers/clients, RFC 8693 user delegation, isolated HTTP portals | [RPC and User Delegation](guides/rpc-and-delegation.md) |
| Mounting operations or handlers into an existing server (such as Kratos) under host ownership | [Embedding in Existing Hosts](guides/existing-hosts.md) |
| Private S3 attachments, bounded async exports, coalesced display reads, optional Valkey cache, cursor pagination | [Files, Exports, and Display Caching](guides/files-exports-and-cache.md) |

## Topic summaries and anchor routing

### Build the first HTTP operation

Keep OpenAPI specs and `oapi-codegen` profiles in each service's `api` directory, handing off `dev/generate/main.go`, `dev/generate/bearer.yaml`, and `dev/generate/bearer.tmpl` together from the same revision. Generate and verify bindings with `just generate http <dir>` and `just check-http <dir>` (or `go run ./dev/generate ...` with `.tools/bin` on `PATH`). See [OpenAPI generation and HTTP operations](guides/http-and-auth.md#openapi-generation-and-http-operations).

### Protect an API with Bearer tokens

Use `web/bearerhttp` (stateless) or `web/bearerapi` (PostgreSQL `App` role) with an HTTPS OIDC/OAuth access-token profile, unique `operationId` scopes, and one reused `*web.ActorPolicy` per operation. Optional literal `PublicGETs` and `SignedPOSTs` routes bypass Bearer auth without weakening protected routing, and optional `Middleware` runs inside admission/probes and outside auth. See [Protect an API with Bearer tokens](guides/http-and-auth.md#protect-an-api-with-bearer-tokens).

### Choose what to limit

HTTP servers hold one admission slot per request through completion and return `503` before authentication when full or draining. Add per-operation token buckets keyed only by verified identity after authentication (`401`) and scopes (`403`), returning `429` before body or receipt reads. See [Request admission and rate limits](guides/http-and-auth.md#request-admission-and-rate-limits).

### Use an existing server

Keep the host in charge of TLS trust, listeners, finite socket read deadlines, admission, telemetry, shutdown, and borrowed `*pgxpool.Pool` lifecycles. Chain `postgres.CheckAppSession` on connect, open embedded resources via `proc.Open`, mount `bearer.Handler` before outer redirects or call product methods directly, and withdraw readiness at the host before closing embedded resources. See [Embedding in Existing Hosts](guides/existing-hosts.md).

### Choose the transaction boundary

Use `db.Read` for bounded queries, `db.Update` for unkeyed mutations, and history or receipt commands for recoverable writes—always executing SQL and enqueues on the callback `ctx` and `pgx.Tx`. Lock membership rows (`FOR SHARE`) on commit, treat results inside a host transaction as provisional until outer commit, and check `command.IsOutcomeUnknown(err)` first on error. See [Choose the transaction boundary](guides/postgres-and-idempotency.md#choose-the-transaction-boundary).

### Recover a write by key

Validate write budgets at startup and choose `command.RunHistory` when product tables already prove original intent and outcome under a unique key, or a standard receipt command when current records overwrite prior decisions. Once the replay window closes, inspect retained decisions via an authorized history read instead of retrying the write. See [Recover a write by key](guides/postgres-and-idempotency.md#recover-a-write-by-key).

### Use a standard receipt

Use `command.JSON` for typed JSON receipts with reconstructible authorized intent, or `command.Run` (`command.Op`) for custom preparation and legacy formats. Scope keys by canonical UUID tenant, caller, and operation; validate before lookup; reauthorize the target before decoding stored intent on replay; check revision and quota only on the winning write; and wrap mandatory jobs in `command.Required`. See [Standard receipts](guides/postgres-and-idempotency.md#standard-receipts-typed-and-explicit).

### Recover a lost reply

Classify failures using HTTP status and RFC 9457 `code` together, preserving authorized lookup during admission closure. On lost replies or `500 outcome_unknown`, repeat the identical authorized request and key only within guaranteed retention; reconcile against the primary database whenever evidence or retention is uncertain, and stop on `403` or `422`. See [Recover a lost reply](guides/postgres-and-idempotency.md#recover-a-lost-reply).

### Distinguish replay, repair and a new request

Identical content never identifies a separate user action. Replaying a lost reply reauthorizes the original resource and returns the saved response without consuming quota or queuing work; deliberate second actions (such as a bodyless resend via `httpcommand.RunNoBody`) require a fresh key and quota check, while failed sends require provider reconciliation under the original delivery identity. See [Distinguish replay, repair, and a new request](guides/postgres-and-idempotency.md#distinguish-replay-repair-and-a-new-request).

### Make background work recoverable

Enqueue River jobs inside the winning business transaction with stable zero-value `jobs.RoutedArgs`, verify producer grants at startup and `/readyz`, and share one maintenance plan (retained kinds, queues, and periodic schedules) across every worker and relay leader on the database. For bounded reports use `exports/exportjob` and `exports/exportworker`; prune completed history only via a dedicated `_cleanup` role after preview. See [Background Jobs and Email](guides/jobs-and-mail.md) and [Bounded async exports](guides/files-exports-and-cache.md#bounded-async-exports-exportsexportjob-exportsexportmigrate-exportsexportworker).

### Send transactional email

Attach `mail/mailjob` for local API enqueue or `messaging/inbox/inboxmail` for event subscribers, render versioned subject/text/HTML templates (`mail/mailtemplate`) after rechecking current eligibility, and send via `mail/smtpworker`, `mail/resendworker`, or tracked local Resend delivery (`mail/resenddelivery`). Remember queue acceptance proves obligation only—assign operational ownership per transport. See [Transactional email](guides/jobs-and-mail.md#transactional-email).

### Receive signed notifications

Fix provider account, environment, and subscription in trusted config and isolate webhook privileges from payment or mail credentials. Use `webhook/ingest` for bounded signature-verified transactional intake with conflict capture (`app.webhook_conflicts`) and attempt-guarded worker processing, or verify directly for custom status/conflict rules—always keeping raw provider payloads out of River jobs. See [Receive signed notifications](guides/messaging-and-webhooks.md#receive-signed-notifications).

### Call another service as a workload

Use `rpc/peerapi` (stateless) or `rpc/pgpeer` (PostgreSQL) with unary mTLS and exact lowercase DNS per-peer method allowlists, attaching process-owned `rpc/peerclient` connections and mapping write uncertainty via `rpc/pgrpc`. Workload certificates grant no user rights; use `rpc/delegation/portal` and `rpc/delegatedrpc` when acting on behalf of an end user. See [RPC and User Delegation](guides/rpc-and-delegation.md).

## Morning handoff checklist

Demonstrate the full user journey, including lost-reply recovery. State what the product reused from nilshift, which domain rules it supplied, what any external host still owns, and which boundaries remain unverified.

Before declaring a backend ready for frontend integration and deployment ([ADR 007](decisions/007-release.md)), deliver:

* Valid, up-to-date OpenAPI and Protobuf contracts verified against freshly regenerated bindings.
* Service-local SQL migrations, least-privilege role grants (`--plan` verified), and runnable configuration templates.
* Working liveness and readiness probes, redacted structured logs, and standard OpenTelemetry metrics matching the portable alert rules.
* Falsifiable unit and integration tests exercising real transport, PostgreSQL, and failure paths (including unknown commit outcomes, revocation, and graceful shutdown).
* Parameterized non-root container build inputs and operator recovery guidance for irreversible side effects.

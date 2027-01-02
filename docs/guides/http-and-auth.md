# HTTP, OpenAPI, and Authentication

[Building a service](../building-a-service.md) · [Quickstart](../quickstart.md) · [API contracts](../decisions/004-contracts.md) · [Runtime](../decisions/012-runtime.md) · [Observability](../decisions/006-observability.md)

Use this guide to choose an HTTP server profile, generate OpenAPI handlers, configure OAuth/OIDC Bearer APIs or browser BFF sessions, bound admission and rate limits, extend strict YAML configuration, keep credentials out of diagnostics, and optionally generate a TypeScript client.

## Assemble an executable and choose a server profile

Build every HTTP or worker binary in four steps:

1. **Contracts.** Define OpenAPI for external HTTP clients and servers and Protobuf for RPCs and events ([ADR 004](../decisions/004-contracts.md)). Version events, generate standard bindings, and never hand-edit generated files.
2. **Storage.** Own the schema, expand first, and grant least privilege ([ADR 011](../decisions/011-postgres.md)). Use the matching profile for application or subscriber delivery creation.
3. **Process.** Choose the smallest runner below for strict configuration, redacted diagnostics, and signal handling ([ADR 012](../decisions/012-runtime.md)). For custom lifecycles use `internal/platform/web`, `internal/platform/proc`, and `internal/platform/service` directly.
4. **Operations.** Bind generated routes to policy. For protected JSON, authorize before parameter binding. The typed adapter uses the verified caller, normalizes keys, and strictly decodes within route and server limits. Pass typed input to the product operation and map its result or error to one response.

| Need | Runner package | Product supplies |
| --- | --- | --- |
| Loopback routes without database or export | `internal/platform/web/httpapi` (`httpapi.Main`) | Service name, default configuration path, and routes receiving configured limits |
| Managed local HTTP or public HTTPS without PostgreSQL | `internal/platform/web/managedhttp` (`managedhttp.MainLocal`, `managedhttp.RunLocal`, `managedhttp.MainPublicHTTPS`, `managedhttp.RunPublicHTTPS`) | Product settings (`managedhttp.Settings` or `managedhttp.HTTPSSettings`), outbound clients, or OTLP export; add startup deadline, TLS certificate/key, and required dependencies for public HTTPS |
| Local or public HTTP/HTTPS API with PostgreSQL | `internal/platform/web/pgapi` (`pgapi.MainLocal`, `pgapi.RunLocal`, `pgapi.MainPublicHTTPS`, `pgapi.RunPublicHTTPS`, `pgapi.MainPublicHTTPSPrepared`, `pgapi.RunPublicHTTPSPrepared`) | Role (`pgapi.App`, `pgapi.Webhook`, or `pgapi.Reader` with `ReaderView`), optional `ConfigFile`, settings (`pgapi.LocalSettings` or `pgapi.Settings`), routes on the supplied pool, write budgets, and schema/access checks |
| Bearer API without PostgreSQL | `internal/platform/web/bearerhttp` (`bearerhttp.Main`, `bearerhttp.Run`) | Optional `ConfigFile`, token profile, generic `bearerhttp.Mount[C]`, protected routes, optional `PublicGETs` / `Middleware`, and required dependencies |
| Bearer API with PostgreSQL | `internal/platform/web/bearerapi` (`bearerapi.Main`, `bearerapi.Run`, `bearerapi.MainPrepared`, `bearerapi.RunPrepared`) | Optional `ConfigFile`, permissions policy, protected routes, optional `PublicGETs`, `SignedPOSTs`, `Middleware`, write budgets, and storage checks |
| Browser BFF site with PostgreSQL | `internal/platform/web/browserapi` (`browserapi.Main`, `browserapi.Run`, `browserapi.Local`) | Optional `ConfigFile`, optional `Writes` budgets, optional custom product `Config` embedding `browserapi.Config`, account lookup/login hooks, optional one-time `CheckSchema`, protected routes mounted with live `*proc.Scope`, optional `Home` / `Middleware`, and product access checks |

Public endpoints authenticate no callers. Protected routes require an identity profile even over TLS.

* **Transport and body bounds.** TLS 1.3 HTTPS servers intentionally serve HTTP/1.1 only for predictable drain and bounded unread-body closure ([ADR 012 trade-offs](../decisions/012-runtime.md#trade-offs-and-reversal-triggers)), and `web.ReadBinary` buffers at most `limit` bytes in memory. For streaming, HTTP/2, or multipart streaming workloads, build explicitly on top of Layer 1 with separate admission and drain budgets.
* **Single-projection reader.** Use `pgapi.Profile{Role: pgapi.Reader, ReaderView: ...}` for a dedicated read-only projection ([dedicated reader](../operations/reader.md)). Direct server builders cannot select the reader role.
* **Pre-pool preparation.** When preparing local credentials, verifiers, or outbound endpoints before opening PostgreSQL, use `pgapi.MainPublicHTTPSPrepared` or `bearerapi.MainPrepared` to validate configuration and attach cleanup on `*proc.Scope` once, returning a builder that receives the open pool.
* **Fresh launches and lifecycle.** Build a fresh server for each launch attempt and give process-wide telemetry one owner. Register cleanup as soon as you acquire a resource, then register required access checks. When assembling directly, arrange cleanup even if assembly returns resources alongside an error. Managed HTTPS and PostgreSQL runners check dependencies before listening and on readiness; always use each check's context because startup ends before serving.
* **Drain and incomplete shutdown.** Runners stop admission, drain handlers, and await autonomous work before closing clients and pools. Preserve [incomplete shutdown](../decisions/012-runtime.md#decision) errors even during failed startup. If any user may still be running, exit with its dependencies open.

## OpenAPI generation and HTTP operations

Keep OpenAPI specifications and generator settings in the service's `api` directory. For a Bearer service, copy `dev/generate/main.go`, `dev/generate/bearer.yaml`, and `dev/generate/bearer.tmpl` together from the same revision and preserve those paths in the product repository. The Bearer template registers handlers with their operation IDs and required scopes. Run `just tools` to install pinned `oapi-codegen` into `.tools/bin` (used automatically by `just generate`, `just check-http`, and `just check-proto`; prepend `.tools/bin` to `PATH` when invoking `go run ./dev/generate` directly).

For a new contract at `approvals/api/openapi.yaml`, run from the product root:

```sh
cp dev/generate/bearer.yaml approvals/api/oapi-codegen.yaml
just generate http approvals/api
just check-http approvals/api
```

For an existing service, keep its profile and resolve `server-handler.tmpl` relative to the profile directory (for example `services/approvals/api` needs `../../../dev/generate/bearer.tmpl`). In an independent product copy, `go run ./dev/generate check` automatically discovers `oapi-codegen.yaml` and `buf.gen.yaml` across the repository (skipping dotfiles, `vendor`, `node_modules`, `testdata`, and top-level `dev/`); pass `check http <dir>` to target one contract. Regenerate bindings from scratch twice and compare before handoff.

| Operation | Platform responsibility | Product responsibility |
| --- | --- | --- |
| Public route | Generated routes on the runner's `*http.ServeMux` | Operations, input validation, and `web.BindingError` as `ErrorHandlerFunc` |
| Bearer route | Generated `api.Register` installs binding error handling and scope alignment | Reuse the exact same `*web.ActorPolicy` instance for registration (`policy.Route()`) and handling |
| Read by ID | Path-only query rejection | Canonical ID validation, visibility checks, and response encoding |
| [Paginated list](../architecture/get-and-cursor-pagination.md) | Strict optional single-value query checks and opaque cursor sealing | Visibility, filters, sort order, position extraction, scope binding, and limits |
| Keyed command | `pghttp.JSON`, `httpcommand.RunJSON`, and `httpcommand.RunNoBody` reject unexpected queries and validate `Idempotency-Key` | Intent, [write and recovery](postgres-and-idempotency.md#recover-a-write-by-key), success status, and domain errors |

On a protected route, authentication, policy, and parameter binding can each refuse before the operation runs. If a check writes a refusal, return immediately; the outer API handler finalizes the response once. On success, use the freshly decoded value, validate required fields, ranges, and combinations, and model omission separately from zero (for example with `*string` or pointer fields) where relevant.

For PostgreSQL handlers, combine receipt and database problem mapping with your domain fallback once via `pghttp.Problems(fallback)`. Preserve `500 outcome_unknown` through timeout or cancellation, use safe defaults for unknown failures, and decide deliberately when to deny (`403`) versus conceal (`404`) missing or inaccessible resources. When an API contract exposes structured field-level validation failures (`400` or `422`), use `web.WriteValidationProblem(w, status, code, title, web.FieldError{Field: ..., Code: ...})` with developer-defined non-whitespace tokens—it fails closed to `500` on invalid statuses or unsafe tokens.

## Protect an API with Bearer tokens

`internal/platform/web/bearerhttp` (stateless) and `internal/platform/web/bearerapi` (PostgreSQL `App` role) handle TLS 1.3 trust, protected route registration, OIDC discovery, [signing key rotation](../operations/README.md), and readiness. Cached JWKS keys can sustain warm replicas during brief issuer outages.

1. **Configure the access token profile.** Supply one HTTPS issuer, explicit system roots or private CA, requesting client, and API audience ([ADR 004](../decisions/004-contracts.md)). Test with a real access token from that client; ID tokens and opaque tokens cannot substitute.
2. **Declare scopes in OpenAPI.** Use the Bearer generator profile, give every operation a unique `operationId`, and declare explicit OpenID Connect or OAuth `bearerAuth` with nonempty scopes. Regenerate bindings.
3. **Align route policies.** Keep public reads outside the protected OpenAPI document and exclude owner-only extensions from portals. Declare required scopes independently per operation; startup checks complete agreement between OpenAPI and registered policies. Store **one** `*web.ActorPolicy` instance per operation and reuse it in both `web.Routes.Policies` and the handler—rebuilding a policy with identical scopes loses the registration grant. Required scopes run before product authorization and binding. `bearerapi.Options.Scope` can also enforce a service-wide scope before protected routing, even on unknown paths.
4. **Authorize on every action.** Use verified `access.Issuer` and `access.Subject` directly in owner queries or resolve a local account/membership first. Recheck current tenant and object access on reads, writes, and replay. Test mounted access, one missing scope, and a cross-tenant caller.

```go
func Mount(pool *pgxpool.Pool, c Config, life *proc.Scope) (bearerapi.API, error) {
	svc, err := invitations.Attach(life, pool, c.TeamID, c.TimeoutMillis)
	if err != nil {
		return bearerapi.API{}, err
	}
	authorize := func(ctx context.Context, access identity.Access) (invitations.Member, error) {
		return svc.Member(ctx, invitations.Subject{Issuer: access.Issuer, Name: access.Subject})
	}
	policy := bearer.ActorPolicy([]string{"invitations.get", "invitations.create"}, authorize, pghttp.Problems(nil))
	s := &server{service: svc, limit: c.MaxBytes, policy: policy}
	routes := web.Routes{
		Register: api.Register(s),
		Policies: map[string]web.RoutePolicy{api.OperationCreateInvitation: policy.Route()},
	}
	return bearerapi.API{Routes: []web.Routes{routes}, Checks: invitations.Checks(pool)}, nil
}
```

### Optional public GET, signed POST, and middleware hooks

Both `bearerhttp.API` and `bearerapi.API` protect application routes by default and allow optional literal `PublicGETs` (`[]web.PublicGET`) on paths below `/`, without percent-escaping or trailing slashes (for example `/v1/hours`, `/v1/catalog`):

* Only `GET` on each exact escaped path bypasses Bearer authentication. `HEAD`, other methods, trailing slashes, encoded alternatives, redirects, and unknown paths remain protected.
* Each handler owns query validation and safe public content. The mixed service still requires issuer trust at startup and readiness.
* Paths across `PublicGETs`, `SignedPOSTs`, protected patterns, and health probes (`/livez`, `/readyz`) must be distinct; duplicates or overlaps fail startup.

`bearerapi.API.SignedPOSTs` (`[]bearerapi.SignedPOST`) additionally lets a PostgreSQL Bearer API reserve one or more exact literal `POST <path>` endpoints outside Bearer authentication (such as Svix- and Stripe-signed webhook receivers on the same API). Verify provider signatures on the bounded body before accepting any payload.

`bearerapi.API.Middleware`, `bearerhttp.API.Middleware`, and `browserapi.Site.Middleware` (built on `web.WithMiddleware`) accept an optional outer `func(http.Handler) http.Handler` hook for cross-cutting concerns such as custom headers or CORS preflights. It runs inside `/livez`, `/readyz`, admission slots (`503`), timeouts, `MaxBytesReader`, panic recovery, OpenTelemetry, access logs, and `Cache-Control: no-store`, and outside authentication, `PublicGETs`, `SignedPOSTs`, and `Home`.

## Sign in with a browser session

Use `internal/platform/web/browserapi` to mount a Go `*http.ServeMux` behind HTTPS OIDC session authentication backed by local PostgreSQL accounts. Product configs may embed `browserapi.Config` to add typed YAML fields (`browserapi.Site[Config]` or `browserapi.Site[browserapi.Config]`), and `Site.Mount` receives `*proc.Scope` so routes can attach scoped clients or job producers. Generate frontend bindings from browser and product OpenAPI contracts. The runner owns authentication routes, encrypted cookies, and sign-out. Never forward browser cookies to downstream services.

```go
func main() {
	opts := browserapi.Options{
		Owner:          "portal",
		ServiceName:    "portal",
		StartupTimeout: 5 * time.Second,
	}
	site := browserapi.Site[browserapi.Config]{
		Accounts: browser.Accounts{
			Lookup:  lookupActiveAccount,
			OnLogin: provisionAccountIfNeeded,
		},
		CheckAccess: checkProductAccess,
		Mount: func(mux *http.ServeMux, pool *pgxpool.Pool, cfg browserapi.Config, life *proc.Scope) error {
			return mountProtectedRoutes(mux, pool, cfg, life)
		},
	}
	browserapi.Main(opts, site)
}
```

* **Accounts.** `browser.Accounts.Lookup` resolves the active account UUID by exact issuer and subject at login and on every protected request. A pre-provisioned directory needs only `Lookup`. Deny missing rows (`pgx.ErrNoRows`), `uuid.Nil`, and explicit refusals (`403`), distinguishing storage failures (`503`). Authorize tenant, object, and action using the verified context account ID. Rebinding invalidates old access; unblocking the same account can restore unexpired sessions.
* **Self-registration.** `browser.Accounts.OnLogin` prepares account state after token verification and before `Lookup` and session creation. Handle concurrent and repeated logins safely. Effects can survive failed session writes or concurrent logout, so protect one-time effects independently and wait for session confirmation before recording a successful sign-in.
* **Provider.** Register the public HTTPS origin, callback, signed-out return, and backchannel logout URLs. Omit the default `:443` port from the browser origin so it matches the browser's `Origin` serialization. Require fresh session IDs after logout and typed session-specific backchannel notifications. Supply CA roots, client ID, and client secret. Request an audience and one product scope together only when mandatory login access-token checks are required.
* **Lifetimes and keys.** Configure attempt, idle, and absolute session limits. Share active binary cookie encryption and rotation keys across all replicas. Follow [rollout and rotation rules](../decisions/004-contracts.md#browser-sessions-and-delegation-failures) before changing attempt windows or retiring keys. Size product command bodies independently of provider backchannel logout (`browserapi.Site.Mount` keeps product routes capped at `Server.MaxBytes` even when the outer server accepts larger logout tokens).
* **Storage and cleanup.** Migrate the session schema (`bash dev/migrations.sh add <dir> sessions`) and application grants, verifying both session and product requirements at release (`migrate.Sessions()`). Run as the application role. Supply optional one-time schema checks in `Site.CheckSchema` and recurring access checks in `Site.CheckAccess`; `browserapi` validates `Options.Writes` at startup and runs product checks alongside automatic session checks at startup and `/readyz`. `browserapi.Local` supplies a live `*proc.Scope` to `Site.Mount` and returns `*proc.Resources` for the caller to close. Schedule [bounded session cleanup](../operations/README.md#retention-and-cleanup) through the application pool even after empty previews.
* **Browser flow.** Serve sign-in and provider sign-out returns at `/` through your frontend or optional `Site.Home`. Navigate to login, submit provider sign-out by same-origin form, and keep reads free of business effects. Session reads preserve idle deadlines; protected activity extends them until absolute expiry.

| Browser observation | Product response |
| --- | --- |
| Session read succeeds | Show the current account |
| Session read returns `401` | Offer sign-in |
| Account check returns `403` | Explain the denial and offer local sign-out |
| Session read returns `503` | Keep the session and allow retry |
| Local sign-out succeeds | Clear private UI state; provider sign-in may still be active |
| Provider sign-out starts or is interrupted | Local sign-out happens first; check the local session if uncertain and never promise that all provider sessions ended |

Test the mounted site against an isolated migrated database and test OIDC provider (covering login, callback pause, and signed backchannel logout). Verify access, denial, blocks during provider outage, and invalidation of signed-out cookies. Check redirects and cookies against the real provider before release.

## Request admission and rate limits

An HTTP server holds one admission slot for the full lifetime of each handler, including replay. Full or draining servers return `503` before authentication. Readiness requires open admission; liveness bypasses it.

When one caller measurably degrades others, apply a product-supplied token-bucket rate limiter per operation and verified identity (nilshift supplies `429 rate_limited` problem mapping and server concurrency admission, not a rate-limiter implementation). Never trust client-supplied identity headers or `Idempotency-Key` values as rate-limit keys.

| Scope | Verified identity |
| --- | --- |
| Team member | Tenant and account |
| Whole team | Tenant |
| Before local account lookup | Verified issuer and subject |
| Service-to-service | Authenticated workload DNS identity |

Enforce authentication (`401`) and required scopes (`403`) first. Consume a token without waiting after membership checks and return `429` before reading the request body or idempotency receipts. Note that authorization still costs work, and invalid input and replay still consume tokens. To protect the membership lookup itself, move throttling before membership lookup and explicitly document that `429` precedes membership denial (`403`).

Replicas may restart with full buckets, and per-replica limits guarantee no global capacity share; strict cross-replica ceilings require separate coordination analysis. Server admission and business invariants remain independent of throttling and caching.

## Strict YAML configuration and mounted secrets

Embed the runner's configuration struct by value with `yaml:",inline"` in your root config struct (River workers include PostgreSQL and optional telemetry; custom schemas may declare settings explicitly and omit telemetry):

```go
type Config struct {
	bearerapi.Config `yaml:",inline"`
	TeamID           string `yaml:"TeamID"`
}

func (c Config) Validate() error {
	if !strict.ValidUUID(c.TeamID) {
		return configerr.New("invitations").Field("TeamID", configerr.Invalid)
	}
	return nil
}
```

* **Validation rules.** Strict YAML decoding rejects unknown fields and bad shapes. `service.ValidateConfig` runs `Validate()` on every embedded anonymous config struct inner-to-outer before running the root struct's own `Validate()`, so adding product validation never shadows base server or telemetry checks. Keep `Validate()` free of network or filesystem I/O, report errors with fixed `configerr` component, field, and reason labels, and unit-test both valid configs and rejections before client creation.
* **Addresses and endpoints.** Use lowercase DNS names, bracketed IPv6 literals, and nonzero decimal ports without leading zeros. JetStream requires a single TLS target such as `tls://broker.internal:4222`. Configure path-style S3 endpoint, signing region, and bucket separately; buckets occupy one path segment and may end in digits (`archive.2026`), while the storage provider decides bucket validity and availability.
* **Mounted files and rotation.** Mount configuration, credentials, and trust bundles as operator-controlled regular files and replace them atomically (`rename`). On PaaS platforms that supply settings via environment variables, adapt [`deploy/entrypoint-env.sh`](../../deploy/entrypoint-env.sh) to render `0600` files and clear `PG*`/`OTEL_EXPORTER_OTLP_*` before `exec`ing the binary. Mounted TLS certificates, database passwords, cookie keys, and provider keys are read at startup and take effect via rolling restart (except OIDC JWKS auto-rotation and JetStream reconnects). Length checks catch some partial writes but can miss in-place edits. `internal/platform/service/secretfile` strips one trailing line ending from passwords and tokens while preserving surrounding spaces (validate token format separately) and bounds binary reads for fixed-size keys. Trust bundles verify peers; supply a separate certificate and private key for local TLS identity. Every certificate in a mounted bundle or identity chain must parse cleanly, including during [rotation with overlapping trust](../operations/README.md).
* **Sizing.** Size HTTP admission, worker concurrency, and PostgreSQL pools around the real bottleneck, counting overlapping deployment replicas, workers, maintenance leaders, migrations, and operator connections. Keep telemetry and shutdown hooks at process boundaries and exclude secrets and personal data from diagnostics.
* **Custom lifecycle hooks.** If you supply low-level worker or RPC lifecycle hooks directly, preserve runner handoffs:
  * **Worker:** invoke the `started()` callback synchronously once before waiting for shutdown—this closes startup and controls cleanup error reporting. Return startup errors without calling `started()`.
  * **RPC:** the drain notification (`peer.WithDrainSignal`) runs synchronously even after aborted startup. Record the deadline, signal dependents, and return immediately without waiting or reentering shutdown.

## Observability and keeping credentials out of diagnostics

Pass the request `context.Context` through every call and structured log. Platform telemetry automatically covers HTTP/RPC latency, status codes, trace correlation, transport spans, auth failures, and database pools. Add product metrics (such as capacity refusals) with low-cardinality attributes. Use standard RFC 9457 technical responses and fixed public error codes for actionable outcomes—never derive public codes or metric labels from request input, resource IDs, or raw errors.

Give one process owner control of logging and telemetry, including the [panic recording policy](../decisions/006-observability.md#decision). Correlate an operation from HTTP access logs through trace spans to queued job metadata; a missing link alone cannot distinguish early refusal from lost correlation, so recheck access and verify durable state with the data owner. Keep idempotency keys, credentials, monetary amounts, SQL text, and provider replies out of shared diagnostics.

Managed HTTP, PostgreSQL RPC, and worker runners support optional OTLP export. Enable it per process with a trusted collector endpoint, explicit CA bundle, and sampling ratio. Unset inherited `OTEL_EXPORTER_OTLP_*` environment variables first—enabled export rejects conflicting environment overrides before the SDK can read local files or alter transport trust. Flush traces and metrics within the shutdown deadline.

### Credential redaction

Log event name, safe operation reference, and bounded outcome. `slog` keys and groups pass through verbatim—naming a string `access_token` does not redact it. Wrap credentials in types with safe `String()`, `GoString()`, and `slog.LogValuer` methods, and remember that formatting, field extraction, or enclosing maps can bypass custom formatters. Never log raw requests, provider replies, or arbitrary errors.

To verify redaction in tests:

1. Install trace, metric, and log collectors with production views (`internal/platform/telemetry/otelviews`) before building the server.
2. Exercise the full layer that emits the signal—calling a mounted handler directly misses the server's HTTP access log.
3. Assert that an expected diagnostic field survives while a synthetic credential stays absent from HTTP responses, logs, trace spans, and metrics. Serialize any test replacements of global telemetry or logger providers.

For optional static leak analysis with CodeQL, copy the log-check query and model pack together. Models resolve against the scanned Go module path, so update moved package paths, model new credential types, and test deliberate leakage in a disposable copy ([ADR 006](../decisions/006-observability.md)).

## Optional TypeScript client

With Node and npm installed, generate typed definitions from your OpenAPI contract and call them with `openapi-fetch`:

```sh
just generate-typescript approvals/api/openapi.yaml web/src/api/approvals.d.ts
```

Regenerate whenever the OpenAPI contract changes. Generator and compiler installs are temporary; Go builds and checks require no Node installation. Inside nilshift itself, run `just check-typescript` with local Docker to verify the generated client against the repository's integration HTTP contracts in `tests/`.

Client recovery rules for browser and TypeScript callers:

* Persist caller identity, tenant, exact intent, `Idempotency-Key`, first attempt time, and original replay deadline together before sending.
* Classify outcomes using HTTP status and RFC 9457 `code` together. Recheck identity and remaining replay window before every retry, even after sleeps or app restarts; newer client instances cannot extend old deadlines.
* Stop automatic retries when timing evidence is missing, on `403`, or on `422`. Once a resource ID or link is confirmed, read that resource directly and preserve retry stops across sign-ins.
* Products own secure token storage, authentication, and wait budgets. Match verified identity and token to one login and API origin to one tenant, exclude credentials and payment tokens from logs and persisted state, and reject monetary values outside JavaScript's safe integer range (or use exact string/decimal representations end to end).

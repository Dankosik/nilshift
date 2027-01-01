# Building a service

[Product vision](vision.md) · [Architecture](architecture/README.md) · [Pattern studies](patterns/README.md) · [Technology stack](technology.md) · [Decisions](decisions/README.md)

Give your coding agent this guide, the platform and one user action. Specify permissions, atomic changes and lost-reply recovery. Include what the user must be able to do after success. Examples verify specific uses.

Start with one method in an importable product package. Choose the [operation](#define-the-operation-first) independently of the host.

* **Direct Go call.** Assemble only the dependencies the method needs. Pass the caller's context, verified identity for protected actions, a separate key for recoverable writes and typed input. No server is required.
* **New service.** Select the [capabilities](#2-select-capabilities-by-topology) you need. Use the smallest [runner](#3-assemble-each-executable-in-four-steps) that can check them at startup and release them at shutdown.
* **Existing application.** [Keep your server](#use-an-existing-server) and reuse a workflow. If a larger transaction is already open, [join it](#choose-the-transaction-boundary) with individual components.

## Define the operation first

What must the caller recover if the first reply is lost and a second edit has already committed? The current record can tell you what to display today. Only retained evidence can prove the first decision.

| What the caller needs | Where to start |
| --- | --- |
| Public information such as opening hours | Use a plain handler with [managed HTTPS](#choose-the-smallest-server-profile). No database, request key or identity provider is required |
| Current data | Use a [bounded read](#choose-the-transaction-boundary) and check visibility in the query |
| Atomic change without replay | Use an update transaction. Plan how to reconcile an uncertain commit |
| A decision already preserved in business history | Use the [history command](#recover-a-write-by-key). Find **estimate approval** in the job producer tests. The approval binds the key, review and confirmation |
| A predictable response and a way to reconstruct intent from authorized facts | Use a [typed receipt](#use-a-standard-receipt). Find **revise and revoke** in the estimate tests |
| A receipt with custom preparation, comparison order or historical formats | Use an [explicit receipt](#use-a-standard-receipt). Find **rename** in the command tests. The hall keeps only its latest name |
| One part of a larger write | Stage the change in the [host transaction](#choose-the-transaction-boundary). Only the host can confirm the whole operation |

Run the package tests from the product root. Open the reported test names in your editor and follow each action into its Go method. Tests without a pool, including **create, replay and get** for tickets, exercise only refusal. Use `go doc` for the public contracts.

```sh
go test -count=1 -v ./internal/platform/jobs/producer ./internal/platform/idempotency/command
go doc -all ./internal/platform/postgres
go doc -all ./internal/platform/jobs/producer
go doc -all ./internal/platform/idempotency/command
```

1. **Identify the caller.** The trusted caller verifies credentials and required scopes, including for direct calls. Resolve the verified identity to a local account and tenant. Pass the resulting product member explicitly. When only the service can issue a membership grant, keep its fields private and reject empty grants and grants from another service. Recheck current rights on the object inside the operation.
2. **Separate intent from identity.** Give a recoverable write its own request key and a typed input. Put the target ID in the input so callers cannot swap two positional strings. Keep generated wire types, token checks and response headers in the transport.
3. **[Choose the transaction boundary](#choose-the-transaction-boundary).** Give one owner the entire decision, including required work. To [recover a write by key](#recover-a-write-by-key), define the scope and retention window before the first send. Enforce business uniqueness separately when two different keys compete for the same resource.
4. **Return a decision.** After success, keep the confirmed ID. To open its details, check access again and read by ID. If that read fails, recover the read. A deliberate second action, such as a resend, has its own key and quota. A lost reply to either action uses that action's original key.

Check the product's imports before wiring the server. An ordinary Go caller should be able to issue the command and read the result without importing a generated API, a Bearer adapter or the web package. Keep HTTP status errors and request decoding in a separate transport package.

The package tests need no Docker. [Verify a write and its recovery](#verify-a-write-and-its-recovery) on PostgreSQL with your own schema and grants before relying on a successful commit.

## 1. Start from one shared platform copy per product

At the product root, copy the platform once and use the product's module path. Share that copy across services. Include only needed build, deployment and observability templates. For a smaller dependency set, copy selected packages with their dependencies and tests ([ADR 003](decisions/003-distribution.md)). Unused components add no binary size, infrastructure, migrations or credentials.

When moving a service, update configuration paths, Go imports, OpenAPI mappings and Protobuf package/output settings. Include the [HTTP generator and Bearer template](#build-the-first-http-operation) when handing off a protected API. Regenerate bindings from scratch twice and compare. Verify outside the workspace without local replacements. Inspect dependencies and start each binary with role-specific credentials alone.

**Check each Protobuf contract explicitly in CI.** Default discovery can miss product contracts and check only the platform envelope.

Copy `dev/generate` without repository tests. Install Buf and your template's Go plugins. Keep `buf.gen.yaml` beside `api/` and reserve `gen/` or `internal/gen/` for Go bindings. From the product root, substitute your contract path.

```sh
go run ./dev/generate check proto loyalty/events/api
```

Checks regenerate in temporary storage without modifying the product. Review unexpected files before removal. To create or refresh bindings run `go run ./dev/generate generate proto loyalty/events/api`, then recheck.

## 2. Select capabilities by topology

A single-transaction PostgreSQL file importer needs only a pool and separate migrator. Skip HTTP, gRPC, caching, messaging and identity providers.

Find import paths and the names to use in Go with `go list -f '{{.ImportPath}} {{.Name}}' ./internal/platform/...` from the product root. Identity verification is independent of the HTTP Bearer adapter.

| Need | Assembly |
| --- | --- |
| External API | OpenAPI bindings, hardened HTTP, strict JSON, RFC 9457, structured logs and optional OTLP |
| Lost reply | [Business history or a receipt](#recover-a-write-by-key), explicit intent equality and current replay access. Neither requires a queue |
| Local background work | Enqueue River in the business transaction. Assign a worker role and exhaustion policy |
| Small downloadable report | [Bounded export command and worker](architecture/exports.md) with snapshot, access, format, size and expiry policies |
| Signed notification | Dedicated verified transactional intake. Define local ownership and what signatures prove |
| Synchronous service call | Protobuf, unary mTLS gRPC and bounded peer client. Delegate user calls through Layer 2 |
| Reliable notification | Outbox with event ID, destination and bytes. Give only the relay JetStream publish credentials |
| Independent reaction | Durable JetStream consumer. Commit inbox, decision and follow-ups before ACK. River only for queued work |
| Latest state | Atomically accept newer full snapshots. Define same-revision conflict policy |
| Independent increments | Apply each fact once with its receipt. Reconcile for completeness |
| Ordered transitions | Choose a [delivery contract](architecture/messaging.md#ordering-and-mixed-release-evolution) before publishing. Check predecessors, repair gaps and resume after restart |
| Sign-in | Fail-closed OIDC/OAuth2 Bearer APIs or browser OIDC sessions |
| Concurrent public reads | Bound and share equivalent local loads. Cache small lag-tolerant projections in Valkey |
| Attachments | [Bounded uploads, authorized downloads and optional cleanup](#private-files) with PostgreSQL permissions, confirmation and expiry |
| Finite provider reply | [Attach a managed HTTPS endpoint](#call-a-provider) with provider routes and validation |
| [Send transactional email](#send-transactional-email) | Local producer or independent subscriber, versioned templates and separate sender |
| Payments and other SaaS | Thin adapters over official SDKs or standard protocols with delivery and reconciliation rules |

**Payments.** Match migrator and worker to one mode per database. Record facts in `local`. For Inventory use `events` to commit facts with publication jobs and run the relay. Workers and relays verify mode before River starts. Only release owners choose for an [existing database](operations/README.md#payments-settlement-mode).

[Assemble one subscriber](#consume-an-event) per reaction. Preserve identity across scaling and broker generations. Test on a fresh database before release. Trace payment to confirmed reservation. Replay must preserve confirmation and one inbox receipt. Every potential River leader must recognize retained kinds and schedule reconciliation even during rollback ([ADR 005](decisions/005-delivery-profile.md)).

### Private files

Use the [private attachment workflow](architecture/attachments.md) for small nonempty files with known length and SHA-256 in private, never-versioned buckets. For different transfer or publication guarantees use the storage adapter directly.

1. Reserve immutable key, length and digest with the product record. Recover by business key or receipt. Separate filenames from keys.
2. Mount HTTP once with server and transfer limits. Before transfer reserve the full final write and reply time or the minimum request budget, whichever is longer. Lower admission independently of existing reservations.
3. Query the authorized target before transfer and again under lock at finalization. Record acceptance only when required. Keep transfers and storage calls outside transactions.
4. Set publication policy. Downloads repeat authorization after verification. Serve status and replay from PostgreSQL during storage outages.
5. For expiring reservations expose terminal keys and next deletion times through a writable view. Register expiry transaction, preview count and permissions check for cleanup. Begin with [preview and recovery checks](architecture/attachments.md#cleanup-and-late-writes).

Before release verify recovery after lost success, no disclosure after mid-transfer revocation and eventual cleanup after late writes.

### Choose what can expire

Workers retain finalized jobs. Keep publication originals and acknowledgements. Determine [the last use of each record](architecture/messaging.md#when-can-evidence-expire) including investigation and restore, then assign cleanup ownership and approve cutoffs per kind.

[Preview](operations/README.md#retention-and-cleanup) one queue and kind under deadline with a separate operator pool. Explicit execution deletes at most one batch. Schedule and record progress without workers or brokers. Orders may prune completed draft checks after reconciliation, Payments completed inquiries after securing review evidence. Browser prunes expired sessions through its application pool.

## 3. Assemble each executable in four steps

1. **Contracts.** Define OpenAPI for external HTTP clients and servers and Protobuf for RPCs and events ([ADR 004](decisions/004-contracts.md)). Version events. Generate standard bindings and never hand-edit them.
2. **Storage.** Own the schema, expand first and grant least privilege ([ADR 011](decisions/011-postgres.md)). Use the matching mail profile for application or subscriber delivery creation.
3. **Process.** Choose the smallest runner below for strict configuration, redacted diagnostics and signal handling ([ADR 012](decisions/012-runtime.md)). For custom lifecycles use the server, process and configuration packages directly.
4. **Operations.** Bind generated routes to policy. For protected JSON, authorize before parameter binding. The typed adapter uses the verified caller, normalizes keys and strictly decodes within route and server limits. Pass typed input to the product operation and map its result or error to one response.

| Executable | Runner | Product supplies |
| --- | --- | --- |
| Loopback routes | `httpapi` | Service name, default configuration path and routes. Handlers receive configured limits |
| Managed HTTP without PostgreSQL | `managedhttp` | Product settings, clients or telemetry export. For public HTTPS add startup deadline, certificate, key and required dependencies |
| Local or public API with PostgreSQL | `pgapi` | Role, settings, routes on the supplied pool, write budgets and schema/access checks |
| Bearer API without PostgreSQL | `bearerhttp` | Token profile, protected routes and required dependencies |
| [Bearer API](#protect-an-api-with-bearer-tokens) or browser site with PostgreSQL | `bearerapi` or `browserapi` | Permissions or account policy and storage checks |
| Unary RPC | `peerapi` locally or `pgpeer` with PostgreSQL | Methods, permitted callers and access checks |
| River worker | `jobs` or delivery adapter | Handlers, business checks and client preparation |
| Release | `postgres/migrate` | Migrations, roles and postconditions |

A [portal](architecture/delegated-portals.md) publishes only selected operations over protected HTTP with managed peers. RPC-only owners check method permissions. Dedicated sources can use [read access to a single projection](operations/reader.md). Use [service-to-service RPC](#call-another-service-as-a-workload) for workloads and the [delegated profile](#delegate-one-unary-rpc-on-behalf-of-a-user) for users. A [browser application](#sign-in-with-a-browser-session) protects all product routes. Size command bodies independently of provider logout.

Choose the profile by caller and data access. Use the single-projection profile for a dedicated reader. For a custom PostgreSQL server, supply a builder that borrows the open pool. When preparing local credentials first, capture the checked configuration and resource scope once. Return a builder that receives the pool after it opens. RPC owners attach required producers during assembly and return a registration function for the standard server.

Build a fresh server for each launch attempt and give process-wide telemetry one owner. Register cleanup as soon as you acquire a resource, then register required access checks. When assembling directly, arrange cleanup even if assembly returns resources with an error. Managed HTTPS and PostgreSQL runners check dependencies before listening and on readiness. Use each check's context because startup ends before serving.

Runners stop admission, drain handlers and await autonomous work before closing clients and pools. Preserve [incomplete shutdown](decisions/012-runtime.md#decision) errors even during failed startup. If any user may still be running, exit with its dependencies open.

### Use an existing server

Keep the [host in charge](decisions/012-runtime.md#host-ownership) of trust, listeners, admission, timeouts, logging and any pool it supplies. Set a finite socket read deadline. An early HTTP/1 refusal can request connection closure while the server is still waiting for unread body bytes. Keep the host framework in the consuming module.

1. **Connect.** For PostgreSQL configure verified TLS, SCRAM and finite waits. Chain the application session check after host setup on every new physical connection. Use the service database and its application login.
2. **Open.** Give assembly a startup deadline and a separate cleanup budget. Register cleanup immediately for owned resources. For writes, bind the budget, validate command formats and attach any required producers once. Check schema once and verify registered access checks before serving. On failure report both setup and cleanup errors.
3. **Serve HTTP.** Mount the complete Bearer handler with the host's trust, token profile and protected routes before an outer router can clean paths or redirect. It authenticates before routing and finalizes responses. For a host-native route, enforce the same order yourself. Verify credentials, scopes and membership before binding input. Call the product method and [finish one response](decisions/004-contracts.md#decision), even if a child was canceled while the request remains live. On a plain multiplexer handle errors before sending final headers or a body.
4. **Probe and stop.** Readiness combines open admission with required trust and access checks under a fresh deadline. Withdraw readiness and refuse new work at the host. Signaling the embedded service alone leaves host routes open. Wait for handlers, probes and background users. Release owned resources in reverse order under a separate deadline. Only the host releases borrowed trust and pools. If drain cannot be confirmed, keep dependencies alive until process exit.

When replacing a server, interrupt an approval reply after the managed API commits. [Recover the write](#verify-a-write-and-its-recovery) through the host and directly in Go with the same verified member, key, input and database. Check the original decision and pending job ID, plus status, body and replay indication over HTTP. Drain an admitted request while refusing new work. Confirm the host can still use its pool after closing the embedded service.

### Build the first HTTP operation

Keep OpenAPI and generator settings in the service's `api` directory. For a Bearer service, take `dev/generate/main.go`, `dev/generate/bearer.yaml` and `dev/generate/bearer.tmpl` together from the same revision. Preserve those paths in the product. The template registers handlers with their operation IDs and required scopes. Install `oapi-codegen` on your PATH.

For a new contract at `orders/api/openapi.yaml`, start with the supplied profile. Run these commands from the product root.

```sh
cp dev/generate/bearer.yaml orders/api/oapi-codegen.yaml
go run ./dev/generate generate http orders/api
go run ./dev/generate check http orders/api
```

For an existing service, keep its profile. Resolve the template path relative to the profile directory. For example, `services/orders/api` needs `../../../dev/generate/bearer.tmpl`. Check each published contract by directory in the independent copy. Automatic discovery covers only template roots.

| Operation | Platform | Product |
| --- | --- | --- |
| Public | Generated routes on the runner's multiplexer | Operations, input rules and platform binding error handler |
| Bearer | Generated registration installs binding error handling | Use the same policy with all required scopes for registration and handling |
| Read by ID | Path-only check | Canonical ID, visibility and response |
| [List](architecture/get-and-cursor-pagination.md) | Strict optional single-value queries or path-only checks for page headers. Paginated reads handle opaque continuation | Visibility, filters, order, position, binding and limits |
| Keyed command | JSON and bodyless adapters reject unexpected queries and validate keys | Intent, [write and recovery](#recover-a-write-by-key), success and domain errors |

On a protected route, authentication, policy and binding can each refuse before the operation runs. If a check writes the refusal, return immediately. The outer API handler finalizes the response once. On success use the fresh value from strict decoding. Validate required fields, ranges and combinations. Model omission separately from zero where relevant.

For PostgreSQL combine receipt and database error handling with the domain fallback once. Preserve uncertain commit recovery through timeout or cancellation. Use safe defaults for unknown failures. Decide when to deny or conceal missing or inaccessible resources.

### Extend a process configuration

Embed the profile by value inline in root YAML. River includes PostgreSQL and optional telemetry. Custom schemas may declare settings explicitly and omit telemetry. Prepare credentials before opening pools. Use ordinary assembly for registrations needing only pool and validated settings.

Strict decoding checks shape. Only the root validator runs, including inherited validators. Override it for product rules and validate nested settings there. Runners enforce infrastructure requirements independently. Avoid I/O. Use fixed component, field and reason labels. Test success and rejection before client creation, including typed launches.

Use lowercase DNS names, bracketed IPv6 and nonzero decimal ports without leading zeros. JetStream requires one TLS target such as `tls://broker.internal:4222`. Configure path-style S3 endpoint, signing region and bucket separately. Buckets occupy one path segment and may end in numbers (`archive.2026`). Providers decide validity and availability.

Mount configuration, credentials and trust bundles as operator-controlled regular files. Replace atomically. Length checks catch some partial writes but can miss in-place edits. The single-line reader strips one line ending from passwords and tokens, preserving surrounding spaces. Validate token format separately. Bound binary reads for fixed-size keys. Trust bundles verify peers. Supply a separate certificate and private key for local identity. Every certificate in a mounted bundle or identity chain must parse, including during [rotation with overlapping trust](operations/README.md).

Size admission, concurrency and pools for the bottleneck, counting overlapping replicas, workers, maintenance, migration and operator connections. Keep telemetry and shutdown hooks at process boundaries. Exclude secrets and personal data from diagnostics.

Custom hooks must preserve runner handoffs.

* **Worker.** Signal success synchronously once before waiting for shutdown. This ends startup and determines cleanup error reporting. Return startup failures without signalling.
* **RPC.** Drain notification runs synchronously even after aborted startup. Record the deadline, signal dependents and return immediately. Waiting inside or reentering shutdown blocks progress.

### Choose the smallest server profile

| Need | Profile |
| --- | --- |
| Loopback | Minimal for routes alone, managed for settings, clients or export. Neither needs database or identity provider |
| Public read | Managed HTTPS alone for static data. Add a reader pool and projection check for a published database view |
| API commands | Bearer with application pool or protected portal for a separate RPC owner |
| Browser | Session authentication, account lookup and current access checks |
| Private method | Workload RPC with PostgreSQL runner if it owns a pool |
| Private method for a user | Delegated RPC with owner method and resource checks |

Public endpoints authenticate no callers. Protected routes require an identity profile even with TLS.

### Protect an API with Bearer tokens

Managed HTTPS with or without PostgreSQL handles trust, protected registration, discovery, [signing key rotation](operations/README.md) and readiness. Cached keys can sustain warm replicas.

1. Configure the provider's [access token profile](decisions/004-contracts.md) with one HTTPS issuer, explicit system roots or private CA, requesting client and API audience. Test a real access token from that client. Login and opaque tokens cannot substitute.
2. Use the [Bearer generator profile](#build-the-first-http-operation). Give each operation a unique ID and explicit OpenID Connect or OAuth `bearerAuth` with nonempty scopes. Regenerate.
3. Keep public reads outside the protected document. Exclude owner-only extensions from portals. Declare the required scopes independently for each operation. Registration checks complete agreement. Store one policy instance per operation and reuse it in the handler. Rebuilding it with identical scopes loses the grant. Required scopes precede product authorization and binding. PostgreSQL APIs can also require a service-wide scope. When configured, it applies before protected routing, even on unknown paths.
4. Use issuer and subject directly in owner queries or resolve account or membership first. Check current tenant and resource access on reads, writes and replay. Test mounted access, one missing scope and a different tenant.

**One public read.** Both managed Bearer profiles protect application routes by default. To publish opening hours, register a separate GET handler on one literal path below the root, without escaping or a trailing slash. Only that method and exact escaped path bypass authentication. HEAD, other methods, trailing slashes, encoded alternatives, redirects and unknown paths stay protected. The handler owns query validation and public content. The mixed service still needs issuer trust at startup and readiness.

Keep the public path clear of protected patterns, probes and signed notifications. Overlap fails startup. PostgreSQL APIs can reserve a separate exact notification path outside Bearer. Verify provider signatures before acceptance.

### Sign in with a browser session

Mount a Go multiplexer behind HTTPS session authentication for local PostgreSQL accounts. Generate frontend bindings from browser and product OpenAPI contracts. The runner owns authentication routes, cookies and sign-out. Never forward cookies downstream.

* **Accounts.** Look up the active account by exact issuer and subject at login and every protected request. A directory needs only lookup. Deny missing rows, empty IDs and explicit refusals. Distinguish storage failures. Authorize tenant, object and action by verified context account ID. Rebinding invalidates old access. Unblocking the same account can restore unexpired sessions.
* **Self-registration.** Prepare the account after token verification and before account lookup and session creation. Handle concurrent and repeated logins. Effects can survive failed session writes or concurrent logout. Protect one-time effects independently and wait for session confirmation before recording a successful sign-in.
* **Provider.** Register public HTTPS origin, callback, signed-out return and backchannel URLs. Omit the default HTTPS port from the browser origin so it matches the browser's serialization. Require fresh session IDs after logout and typed session-specific notifications. Supply CA roots, client ID and secret. Request audience and one product scope together only for mandatory login access-token checks.
* **Lifetimes.** Set attempt, idle and absolute limits. Share active binary cookie and rotation keys across replicas. Follow [rollout and rotation rules](decisions/004-contracts.md#browser-sessions-and-delegation-failures) before changing attempt windows or retiring keys.
* **Storage.** Migrate session schema then application grant. Verify both session and product requirements at release. Run as application role. Add product access checks alongside automatic session checks at startup and readiness. Schedule [bounded cleanup](operations/README.md#retention-and-cleanup) even after empty previews.
* **Browser.** Serve sign-in and provider sign-out returns at the public origin root through a frontend or optional exact-root read handler. Navigate to login. Submit provider sign-out by same-origin form. Session reads preserve idle deadlines. Protected activity extends them until absolute expiry. Keep reads free of business effects.

| Browser observation | Product response |
|---|---|
| Session read succeeds | Show the current account |
| Session read returns 401 | Offer sign-in |
| Account check returns 403 | Explain the denial and offer local sign-out |
| Session read returns 503 | Keep the session and allow retry |
| Local sign-out succeeds | Clear private UI state. Provider sign-in may still be active |
| Provider sign-out starts or is interrupted | Local sign-out happens first. Check the local session if uncertain. Never promise that all provider sessions ended |

Test the mounted site with an isolated migrated database and test provider (login, callback pause, signed logout). Verify access and denial, blocks during provider outage and invalidation of signed-out cookies. Check redirects and cookies against the real provider before release.

### Choose what to observe

Pass request context through calls and logs. Platform telemetry covers latency, status, trace correlation, transport spans, auth failures and pools. Add business metrics such as capacity refusals. Use standard technical responses and fixed public codes for actionable outcomes. Codes appear in logs, traces and metrics. Never derive them from requests, IDs or errors.

Give one process owner control of logging and telemetry, including the [panic recording policy](decisions/006-observability.md#decision). Follow an approval from the access log through the trace to the job metadata. A missing link alone cannot distinguish early refusal from lost correlation. Recheck access and ask the data owner to confirm the decision and linked work. Keep request keys, credentials, amounts, SQL and provider replies out of shared diagnostics.

Managed HTTP, PostgreSQL RPC and workers support optional OTLP export. Enable it per process with a trusted collector endpoint, CA bundle and sampling ratio. Remove inherited `OTEL_EXPORTER_OTLP_*` settings first. Enabled export rejects conflicting configuration sources before the SDK can read local files or override transport settings. Flush traces and metrics within the shutdown deadline.

### Keep credentials out of diagnostics

Log event name, operation reference and bounded outcome. Keys and groups pass through verbatim. Naming a string `access_token` cannot mask it. Give credentials safe structured representations. Formatting, extraction and enclosing maps may bypass redaction. Never log whole requests, provider replies or arbitrary errors.

Install collectors with production views before building the server. Exercise the layer that emits the signal. A mounted handler alone misses the server's HTTP access log. Verify a useful field survives and a synthetic credential stays out of responses, logs, spans and metrics. Serialize global provider or logger replacements.

For optional CodeQL copy log check and model pack together. Models resolve against the scanned module. Update moved packages, model new credentials and test deliberate leakage in a disposable copy ([ADR 006](decisions/006-observability.md)).

### Prepare a database for a new service

Keep `deploy/postgres.sql` beside the platform. Use it as the cluster operator to provision the database, schemas and selected logins. The migrator creates objects with granted schema permissions. Leave database and schema ownership with the operator. Supply only the matching login to each process. Business tables alone need `app`. Local mail needs `app,worker` with separate grants and pools.

Embed one numbered migration sequence. Extend the chosen profile with receipt and product checks and use the returned options. Inspect the combined plan for all required roles and checks, including queue and delivery grants. Check keys, columns and access. Use custom checks for multi-role tables, views and domain invariants.

Copy `dev/migrations.sh` and `.squawk.toml`, install Goose and Squawk and request features from the module root. For receipts and local mail, generate and check migrations, then inspect the plan.

```sh
bash dev/migrations.sh add cmd/migrate/migrations receipts mail-app
bash dev/migrations.sh check cmd/migrate/migrations
go run ./cmd/migrate --plan
```

Select features by writer from the tool’s usage message. Applications write receipts and sessions. Workers write inboxes. Grant enqueue and delivery creation to the producer. Export commands also need receipts.

Add features together or in later releases. Adding mail after jobs reuses shared snapshots only when their names and contents match. A conflicting snapshot or a request with nothing new fails before writing files. Verify owner, roles, file order and checks against the plan. Commit [snapshots](decisions/011-postgres.md#reusing-platform-sql). Append corrections without changing released files.

* **Docker.** The disposable PostgreSQL fixture needs the provisioning script at the product root. It runs the service migrator over loopback with TLS and SCRAM, grants runtime access after verification and handles cleanup. Use one role per pool. Rerunning the database's original migrator checks that release again. To [rehearse an upgrade](#verify-a-write-and-its-recovery), run the replacement from a separate service directory on the same data.
* **Test data.** Use the application for user actions and the fixture’s migrator connection for setup and inspection. Grant membership, register a device, revoke access, retry with another device and check committed rows. Keep SQL in the product. Reserve explicit cluster provisioning and operator access for multiple databases or privileged faults.
* **Deployment.** Operators provision logins and credentials, migrate separately and grant initial runtime access after verification. Provision readers separately. Verify rejection of missing and excess grants even on no-op runs.
* **Example.** An exhibition editor atomically updates a reviewed title, records a receipt and queues mail. Visitors read only the public projection. Only workers receive sending credentials, recheck eligibility and render plain text and HTML.

### Choose what readiness promises

Check only operations each binary promises. A readable credential can still be rejected. Exercise required dependencies under the runtime identity before admission and on readiness. Keep optional providers out of local recovery. Orders checks authorized receipt lookup on a primary even when transactions default to read-only. Exclude standbys.

| Boundary | Checks |
| --- | --- |
| Release | Full schema and grants. Reuse single-role declarations at runtime. Reject missing or excess grants including other roles and `PUBLIC` |
| Startup | Schema before access. Verify result types, validated constraints and conflict targets. Plan complex writes without execution |
| Startup and readiness | Actual projections, locks, effective rights and whether the table accepts the columns each writer supplies. Require a writable primary for commands and required enqueues. Use primary read checks for authoritative reads |
| Dedicated reader | Use the HTTP profile that declares one view. Direct server builders cannot select the reader role. The profile verifies restricted grants. Exercise the projection without rows and supply any additional access checks |
| Receipts | Combine both product checks, schema and access, with receipt checks once per pool. Startup requires an ordinary, logged table and verifies layout, constraints, immediate uniqueness and insert plan. Both phases check writability, insert grants and replay query. Export commands already cover shared pools |
| Recovery | Business records proving outcomes need no receipts. For write outages require only lookup, necessary reads and current authorization |

For a PostgreSQL RPC owner, check schema once after opening the pool. Attach producers during assembly. Verify product access and registered queue requirements before serving and repeat both on readiness. Check that removing an enqueue grant blocks cold startup and makes a running API unready until access returns.

Reuse queue, delivery and messaging checks. Share one deadline per probe and release connections before reacquiring. Probes cannot guarantee commits. Custom transports such as signed receivers without health routes own both checks.

River workers verify [retained job kinds and queues](decisions/005-delivery-profile.md#changing-local-work) against the registry, including aliases, at startup. Readiness repeats current access and dependency checks without rescanning retained jobs. Register required dependencies with the handlers. Defer tolerable remote outages to readiness. The host checks any pool it supplies.

Bound startup stages within the process budget. Bind optional diagnostics under startup context before intake. Use fresh probe contexts. Readiness starts no earlier than job client startup or subscriber iterator opening.

### Choose the display read path

Read directly for fresh decisions and read-after-write. Measure per-replica overlap before sharing and reuse before caching. Compare latency, refusals, SQL, write impact and readiness.

For lag-tolerant public projections ([ADR 008](decisions/008-cache.md)) follow these steps.

1. **Identify.** Normalize environment, service, source and history, format, tenant, visibility, locale, object and other result inputs into one comparable key. Encode namespace and key together with platform component encoding. Validate embedded identity on hits. Concurrent typed collisions fail closed. Exclude personal fields and reader credentials. Keep keys and projections immutable, including nested values. Avoid pointers, slices and maps.
2. **Authorize.** Authorize before decoding protected input and lookup rights before invoking the view. The view checks delivery per reader even for absence or authorized source reads. Allow unconditional delivery only for permanently public data.
3. **Size.** Assume cold caches across overlapping replicas. Where possible keep pool loads below display slots below HTTP concurrency. Reserve separately for per-reader checks, writes, direct reads and readiness. One connection or HTTP slot leaves no reserve. Limits bound occupancy without guaranteeing admission or preventing locks.
4. **Share.** Create one source per pool at startup. Per-view sources multiply projection allowances. Even with a reserve, allow at least one load and bound participants per view. Readers leave independently. Without an external cache a later reader can still join an older load. Each replica awaits unfinished work on shutdown.
5. **Cache.** Disable raw Redis driver logs at process startup or install a redacting logger for all Redis clients in the process. Attach Valkey once with standard timeouts and only `GET` and `SET` in the display namespace. Leave time after lookup for fallback reads. Fill within remaining time. Budget final authorization and response separately. Expire after positive whole milliseconds. Writes leave copies intact and late fills can follow commits.

### Choose what to limit

HTTP holds one slot through each handler, including replay. Full or draining servers return 503 before authentication. Readiness needs admission. Liveness bypasses it.

If one caller measurably slows others, use a token bucket library per operation and verified identity. Never trust client identity headers or idempotency keys.

| Scope | Identity |
| --- | --- |
| Team member | Tenant and account |
| Whole team | Tenant |
| Before lookup | Verified issuer and subject |
| Service | Authenticated workload |

Authenticate (401) and check scopes (403) first. Take a token without waiting after membership checks. Return 429 before body or receipt reads. Authorization still costs work. Invalid input and replay still consume tokens. To protect lookup move throttling before membership and document 429 precedence over membership denial (403).

Replicas may restart with full buckets. Limits guarantee no capacity share. Strict shared ceilings need coordination analysis. Server admission and business rules remain independent of throttling and caching.

### Call another service as a workload

Workload certificates grant no user rights. The data owner authorizes tenant, object and action. For example, storefront reads stock, checkout also reserves it and monitoring only probes readiness.

Choose one access policy per unary method. Workload calls reject user credentials. [Delegated calls](#delegate-one-unary-rpc-on-behalf-of-a-user) verify the workload and the user's token, audience, client and scopes together. [Unary decoding](decisions/012-runtime.md#decision) can fail before method authorization.

* **Owner.** Register generated gRPC services. Grant methods per exact client DNS identity. Share grants only for identical rights. The workload profile lets every admitted peer probe readiness. The delegated profile requires a separate probe grant.
* **Managed server.** At startup nilshift checks that each granted method is registered and unary. The workload runner requires a policy for every configured peer.
* **Existing server.** The host verifies method registrations and sets its own streaming policy. Unary authorization covers only unary calls. The host also owns verified mTLS, message limits, deadlines, health registration and drain.
* **Storage.** Choose standalone for stateless services. For PostgreSQL use an application write budget or [a dedicated reader projection](operations/reader.md). The reader profile verifies grants at startup and readiness. Test required access by query in both phases.
* **Caller.** Attach one process-owned connection per destination and trust profile. Keep the generated client. Choose request clients for replies and worker clients for jobs. Required outages fail readiness and protected startup. Local gateways may still start. For optional peers decide [when a read may be omitted](architecture/delegated-commands.md#when-may-a-read-be-omitted) per operation.
* **Identity.** Checkout may dial `10.2.0.15:8443`, expect `inventory.internal` and present `checkout.internal`. Telemetry aliases grant nothing. Use explicit CA files and role-appropriate certificates matching one exact lowercase DNS identity. Roll processes after replacement. Connection alone cannot prove readiness.
* **Verification.** Use disposable test-server certificates. Try the same method with allowed and denied clients, plus readiness-only access. Verify [evidence of refusal or uncertain commit](architecture/delegated-commands.md#who-decides-whether-a-command-ran) over transport. Preserve keys through recovery.

### Delegate one unary RPC on behalf of a user

Serve HTTP directly when one process owns contract and data. For separate user-facing services configure a [delegated portal](architecture/delegated-portals.md). Workload-only calls need no delegation.

1. Bind one generated client per owner to address, exclusive TLS identity and audience. Require issuer discovery with token endpoint. The process owns readiness, drain and cleanup. Define [evidence required for a delegated command](architecture/delegated-commands.md) before mapping failures.
2. Both portal and owner validate a write budget at startup even for read-only routes. For writes allow more HTTP time than portal response plus owner write reserves. RPC must also exceed the owner reserve. Exchange and RPC share remaining HTTP time.
3. Forward the scopes admitted by the operation policy. For reads validate parameters and call the read method. Whenever commit is possible, use the keyed command adapter and forward the normalized key. Preserve call errors. Declare only promised business rejections.
4. Owners grant methods per workload and share mandatory user scopes across entry points. Enforce all scopes before handlers. Resolve the product principal and check current access before acting or disclosing results or conflicts.
5. Supply success checks such as matching object or usable ID. Layer 2 exchanges tokens, isolates metadata, makes one logical call and checks replies. Invalid reads mean bad gateway. Unusable write replies leave outcomes unknown.

Use the [owner's evidence](architecture/delegated-commands.md#who-decides-whether-a-command-ran) when mapping a timeout. Return 504 for a timed-out read or when the write stopped before dispatch or the owner confirmed it did not commit. Missing or conflicting evidence after write dispatch leaves the outcome unknown (`500 outcome_unknown`). A failure building the reply cannot prove rollback.

After reply loss check known resources first. Replay only identical user, operation, parameters and key within confirmed scope and retention. Replay can create missing resources. Changing offices can duplicate Booking reservations under one key. Stop and reconcile on denial, uncertain scope or window, or unusable success.

Before rollout verify clocks, trailers and intermediary retries. Correlate trace, stage, operation, public code and evidence source without tokens, metadata, keys or personal data. Compatible contracts and decisions permit portal-only rollback. Preserve records, receipts, pending work and original keys without mass replay.

### Choose the transaction boundary

| Need | Path |
| --- | --- |
| One current query or list | Pass the parent context and a read limit. Use the callback context for the query. The bounded read reserves response time once and caps pool acquisition within that limit |
| Several related queries | Share the callback context and connection. A common deadline gives no common snapshot. For one view of the data use a single statement or a transaction with suitable isolation |
| Part of an existing transaction | Pass its context and transaction directly to the query, change or [producer](#make-background-work-recoverable). The host owns commit, rollback and recovery of the complete operation |
| Atomic work with caller deadline | Transaction helper with session or longer write limits |
| Ordinary change | Bind the write budget to the request timeout and pool at assembly. The update workflow attempts commit after a successful callback and rolls back on callback error |
| Recoverable write | Use a [history or receipt command](#recover-a-write-by-key). Both manage lookup and transaction completion under one operation budget |

Updates and commands reserve commit and response time from the parent context. Use the supplied work context and transaction for all SQL and enqueues. Reacquiring a connection can block even a single caller or commit part of a change separately.

**Inside a host transaction, results are provisional.** A second call can see the first call's uncommitted approval and report no new insertion. Neither call proves that an approval or job exists outside the transaction. Roll back the whole change if a required step fails. Report success only after confirmed commit. If confirmation is lost, reconcile the outer operation.

Routes admit callers. Owners enforce tenant, object and action rights.

* **Read.** Include permission in the query if snapshot visibility suffices. Revocation can overlap.
* **Commit.** Take a [shared lock on the membership row](operations/reader.md#membership-locks) in the winning transaction before changes to serialize revocation.
* **Replay.** Check current rights on the original object before revealing the result or a mismatch. After a lost insert race, use the transaction that still holds the connection. Permission to recover a creation can differ from permission to read the current object.

Preserve an unknown write outcome first, even on timeout or cancellation. For RPC writes, map documented business rejections next, then handle cancellation, deadlines and other failures. For HTTP, use the standard command and database problems before falling back to product errors. Without keys require independent evidence before retry.

### Recover a write by key

Validate the write budget at startup and apply it once per operation. Leave work time after commit, response and portal reserves. Direct signed intake uses its own commit budget.

**Business history.** Use the history command when the product preserves the original input and result under a unique key for the whole recovery window. Supply the tenant, principal, operation and key. The product defines the identifier formats, checks current access, compares intent and decides who wins. An optional lookup can resolve replay early. In the transaction, either commit a new decision with all required work or return an existing decision that survives rollback. Notes recovers a revision this way without a queue or a separate receipt table.

**Read or replay.** Retrying a write can create a missing decision. Once the replay window closes, use an authorized [history read](architecture/README.md#shared-vocabulary) to inspect a retained decision by key. A refusal can hide a committed decision. Keep the original key and reconcile with the record owner.

**Revocation.** To read their own approval, an employee needs an explicit grant for the tenant and original estimate. The estimate management HTTP operation revokes membership only. A separate history grant survives. The record owner can revoke both atomically through the Go operation for full revocation, with its own key. Upgrade every path that promises full revocation before issuing grants.

**Separate receipt.** When business history is insufficient, choose a [standard receipt](#use-a-standard-receipt). History and receipt commands follow the same [lost reply rules](#recover-a-lost-reply).

### Use a standard receipt

Prepare a candidate without effects. It can lose a race. If new decisions require a remote read, check for authorized replay first, release the connection before calling, reserve persistence time and arbitrate locally.

The typed command validates the stored response, calls the authorized read and checks the reconstructed facts against the stored intent before comparing the new request. For example, an estimate revision can recover the reviewed revision from the saved result if every edit advances exactly once. Preserve those facts through retention. Query rights and facts together when they need one snapshot. With an explicit command, the product controls preparation and replay checks. Both paths require validation before lookup.

Both receipt paths give the winning change the database time of receipt insertion. For a deadline measured from acceptance, add the product duration to that time and persist it in the same transaction. The candidate response has already been encoded. Keep the enqueue clock for deadlines measured from enqueue.

Return the confirmed result, which may replace the candidate. On error discard the result and check for an unknown outcome before handling timeouts. For a JSON response with a replay indicator, declare that header in the HTTP contract and send it only on authorized success. Keep a custom response writer for resource links, polling instructions or contracts without that indicator. A portal can only expose a replay decision confirmed by the owner.

The saved success status belongs to the receipt format even for Go and RPC callers. If an invitation requires 201 and the stored status is 200, recovery is unresolved. An internal RPC error alone cannot establish rollback.

Scope keys by tenant, caller and operation. Standard receipt commands require canonical lowercase, nonzero UUIDs for the tenant, caller and key. Accept a single quoted key on HTTP. Keep the input out of the key so a changed request conflicts. Define intent fields, equality, success status and format versions together for [readability across releases](architecture/conditional-editing.md#retention-and-release). Share status with the HTTP writer. Use value equality only for canonical fields. Exclude rollout settings.

1. Validate common input before lookup. Concurrent inserts may wait within budget. Require evidence of matching execution for `409 idempotency_in_progress`. Lock timeout alone proves nothing.
2. On hits and lost insert races verify the saved response, including its expected status. Authorize the original target before decoding intent. If the target cannot be established, preserve uncertainty. To detect a receipt pointing at another accessible object with identical inputs after an independent restore, persist and check the scoped key on the product row. Skip feature and quota checks.
3. Only winners check revision, feature availability and quota. Protect access through commit. Atomically save receipt, quota, changes and required jobs with frozen choices, versions and inputs. Refusals leave keys unused unless explicitly recorded.
4. If work is required, [choose its delivery path](#make-background-work-recoverable) at assembly. Return an enqueue failure to the transaction owner to roll back the entire write. Recheck expiry and eligibility per attempt. Keep provider and broker calls outside transactions and credentials with their users.

### Recover a lost reply

Preserve authorized lookup during closure. Follow [client recovery](decisions/004-contracts.md#client-recovery) using the status and problem code together. For a lost HTTP reply, the owner may already have confirmed the write. A lost commit reply can leave even the owner uncertain. Reconcile against the primary. A single empty read cannot establish rollback.

| Observation | Next action |
| --- | --- |
| Approval confirmed with 201, then GET returns 504 | Keep the approval number. Resume the read |
| Lost HTTP reply or uncertain commit (`500 outcome_unknown`) | Check the original tenant, caller, operation, key, input and replay window. Repeat the identical authorized request only within guaranteed retention. Stop and reconcile if evidence may be lost or the window is uncertain or expired |
| 409 `version_conflict` with a fresh key | Reread the estimate and reconsider the change |
| 422 `idempotency_payload_mismatch` on a reused key | Find the original request. Never replace the key automatically |
| 403 after revocation | Stop until access is confirmed. Denial can hide an earlier success |
| 499 `request_canceled` | A child or the whole request was canceled. Reconcile pending writes. The response alone proves neither disconnect nor rollback |
| 503 during required enqueue | Investigate the failure. Only confirmed rollback rules out acceptance of that attempt. Neither 503 nor 429 settles an earlier attempt |

**Changing saved formats.** Check the stored intent, response and job input separately against records from the previous writer.

* Normalize equivalent requests to the original intent before comparison and storage. If omission meant weekly, explicit weekly replays the same export and daily conflicts. Workers must still produce weekly totals for old jobs.
* Reuse the same reader if it preserves the old meaning. For example, an absent reason can mean no reason. Keep a reader for the previous format if the new one rejects or reinterprets it. Replay the original response and ID without rewriting the receipt or adding history.
* The standard export command stores the filter as receipt intent and binds the operation and key separately in the job input. If the old filter wraps the intent and key, keep the existing command. Verify both against the owner's run before returning its ID.

Treat unknown formats, corrupt records and broken bindings as `outcome_unknown`. Preserve the key for reconciliation. After access is revoked, deny both matching and conflicting retries.

For gradual rollout choose one source. Otherwise omit configuration.

* Strict startup YAML for infrequent changes tolerating replica disagreement. Default new features off.
* A PostgreSQL record locked by every writer through commit for strict closure. Update it to close admission.
* Local SDK evaluation by team for managed segments or percentages. Limit snapshot age and allow replica disagreement.

Missing required sources return `503 dependency_unavailable` for new work only.

### Save a reviewed revision

For stable tenant and caller UUIDs and predictable results, use standard receipts. Bind target, reviewed revision and proposed change. **Check revision only in the winning write** so retries recover earlier saves. Reread for current state.

* Exhibition notices use edit IDs for separate obligations and exhibition IDs for current recipients. Retain the accepted version for historical content.
* Notes uses PostgreSQL edit history as its only receipt. Advance once per save. Keep stale drafts, review current data and submit new decisions under fresh keys. See [Conditional editing and recovery](architecture/conditional-editing.md) for permissions, retention and upgrades.
* Enforce shared invariants across distinct records, such as Booking room exclusivity. Services without conditional edits need no extra infrastructure.

### Distinguish replay, repair and a new request

| Intent | Decision | Effect |
| --- | --- | --- |
| Recover invitation or resend | Reauthorize the invitation. Compare original recipient for creation or invitation ID for resend | Replay the original response (201 for creation, 202 for resend) without consuming quota or queuing mail |
| Request another email | Fresh key for local mail's bodyless resend | Commit receipt, slot, delivery and job together |
| Repair failed send | Reconcile provider evidence within the delivery window | Preserve delivery ID and provider key |
| Switch reservation transport | Match customer, office, room and key. Recheck room access | Reservation records the decision. Only the winning insert queues confirmation |

Invitations checks membership in one configured team before binding. For [resends](operations/release.md#invitation-resends), verify the creator still has read, invite and invitation access before checking quota. An occupied slot returns 429 and leaves the key available. Acceptance timing is independent of retention and delivery.

For keyed requests without payloads use the bodyless adapter with generated routing and authorization. Validate resource IDs and map results once. Publish extensions only to clients of supporting binaries. Identical content cannot identify separate actions. Report lost commit replies as uncertain. Without keys reconcile before resubmission.

### Verify a write and its recovery

Mount routes with the application pool on an isolated migrated database. Run startup checks. Keep a separate control connection and disable workers and cleanup. Locate signed request, write barrier and lost reply helpers from the product root.

```sh
go doc -all ./internal/platform/identity/bearer/bearertest
go doc -all ./internal/platform/postgres/postgrestest
go doc -all ./internal/platform/web/webtest
```

1. **Authorize.** Match test issuer, client and audience across handler and token. Configure routes, subject, scopes and issuer-specific database grants. Rebuild each request from method, target, unquoted UUID key and optional JSON. Missing credentials and insufficient scopes must leave no effects.
2. **Disconnect.** The loopback helper captures a fresh protected request's reply, waits for one normal handler return and requires disconnect. Relative targets use HTTP. Use HTTPS to prove TLS beyond direct calls. For a custom host, count requests at the server. A client that can recreate a keyed request body may retry transparently and hide the lost reply. Verify one completed attempt before explicitly retrying.
3. **Replay.** Compare status and resource ID with a consistent control snapshot. Count rows before checking links. Expect one invitation, receipt, pending delivery and available job targeting it. Repeat within retention and compare response and full snapshot including job IDs.
4. **Contend.** Give the HTTP helper a deadline, pool, control connection, table, handler and two fresh requests sharing a new key. Observe both sessions blocked before releasing the table barrier. Check replies in order and committed effects. Outside HTTP use the barrier directly. Test row guarantees separately by locking the row and observing blockers.
5. **Revoke.** Retry with a valid token and both matching and changed input. Verify refusal without disclosure or change.

When checking a second transport, repeat the same decision through both entry points. Compare the promised response fields as well as the durable result. Inspect committed effects even on a timeout or unexpected response. Check the user's next action separately, such as reading a booking after signing in again.

HTTP reply loss preserves database acknowledgement. For uncertain commits pause replies on a dedicated proxied database connection. Withheld bytes or missing rows during execution prove no outcome. Confirm commit independently before disconnect. Resume for reuse or shut down to close and join all sessions. Reconcile on lost access or uncertain windows.

Use workers for execution and real brokers for redelivery. Verify production ingress and providers separately from local simulations.

**Rehearse an upgrade on one database.** Unpack the previous release from the repository root into an empty temporary directory (`git -C "$root" archive "$release" | tar -x -C "$previous"`). Running the archive from a test package can omit the migrator. Keep separate trees because the cluster caches migrators by directory. Append migrations without changing released files.

1. **Provision once.** With unchanged roles, start the test cluster at the product root and provision the previous service directory containing `cmd/migrate`. The built migrator's offline plan selects the database owner and runtime roles. Check the returned role configurations against the intended deployment.
2. **Leave work pending.** Run the previous writer from its own tree with the returned application configuration. Save the request, reply, receipt and linked job ID and arguments. SQL fixtures on the old schema establish compatibility only with the supplied data.
3. **Upgrade and repeat.** Build and run the new directory's migration command against the original owner. Check its exit status and expected migration count. Run it again and require success with no new migrations. After each run verify the expanded schema, grants and unchanged decision and pending job.
4. **Replay and execute.** Retry the same key and input through the new API before and after running the new worker. Expect the original reply and a single job. Verify the business effect directly. For a delivery bonus, check one credit for the right shipment, courier and amount.
5. **Rehearse the reverse path.** Pause new requests while keeping authorized recovery and processing available. Check the original job, its queue, arguments and final effect. Verify that every proposed rollback reader honors the latest permissions and decisions. Retire writers that could omit newly required work before enabling it. An old replay must never create that work retroactively.

Try this from a clean nilshift checkout with Go, just and local Docker. The previous museum API saves a title change and stops. After migration, a separately built API enforces a new replay permission. It must refuse recovery when access is revoked and return the original decision when access is restored. The upgraded worker must send one notice to the curator through a local HTTPS receiver.

```sh
go mod download
just tools
go test -tags=integration -race -count=1 -run '^TestMuseumUpgrade$' -v ./tests/adoption
```

### Make background work recoverable

Reuse mail, export, webhook or publication workflows where appropriate. Otherwise use delayed jobs for deadlines or periodic scans for maintenance. Record periods owed and completed when missed ticks matter.

Verify the writing role against the migration. For example, the standard export schema lets the application create runs. A payment worker cannot create one in its settlement transaction. Opening an application connection there would lose atomicity.

1. Set stable River kind and queue defaults available on zero-value arguments. Reuse for registration, scheduling and selective cleanup. Pass profile-selected queues consistently.
2. Migrate the queue and grant producer access. Attach the producer to the writing pool for startup and readiness checks including product grants. If recovery must remain available during write outages, give the authorized lookup its own read checks.
3. Enqueue in the business transaction. Propagate errors. Include the due time and reservation revision for each renewal. A confirmed commit records the obligation. Verify execution and external delivery separately. Plan for exhausted attempts.
4. For short local work register queue concurrency, the transactional change and a confirmation read. Select the worker pool once at launch. The worker commits the change with completion of that attempt. After an uncertain commit it checks both on the same database. Inconclusive evidence leaves the outcome unknown. Rebuild any product dependencies tied to a previous pool. Reconcile external effects with providers before retry.
5. Prepare credentials before opening the pool. Share one registry across mail and exports. Register product checks, clients, handlers and optional diagnostics. Discard the registry on registration error and freeze it during execution. Failed readiness may leave workers consuming. Allow [drain time](architecture/messaging.md#starting-a-worker) after cancellation for the longest confirmation or delivery update.
6. Share one [maintenance plan](architecture/messaging.md#starting-a-worker) across workers and relays before enabling writers. Include retained kinds, queues and schedules. Decode old arguments through rollout and recovery. Verify leadership changes, success and rollback. Decide [what can expire](#choose-what-can-expire) separately.

Keep work local unless independent subscribers need a fact. Follow the [publication and subscription guide](#publish-and-consume-a-business-fact) for those.

**Exports.** Reuse status resources identifying one request. Tickets needs a [separate export](architecture/exports.md) per snapshot. Bind filter, equality and authorization. Apply admission only to new work. Commit receipt, run and job together. The receipt identifies the run, the run records success beyond expiry and the queue tracks attempts. Scope status and downloads to owners. Hide unauthorized links.

Register the snapshot writer and hold access through publication. New claims supersede older ones. Check decisions and live claims before reconciling missing or terminal jobs. Only reproducible files permit this recovery. Charges need provider evidence.

### Publish and consume a business fact

Share one typed Protobuf contract per versioned subject. Writer, relay and reader reuse a pure domain check against envelope entity, revision and causal link. Keep destinations with producer and relay so readers need no queue import.

1. Attach the route at assembly. Atomically enqueue typed payload, entity and occurrence time with the winning change. Let the writer allocate a fresh event ID. If the decision already has an event ID, encode with it and enqueue the original bytes. Propagate errors. Recover replies by receipt.
2. Verify route and contract for notices. For authoritative facts store publication reference and any variable destination with the decision. Compare event ID, job ID and digest before sending or redriving original bytes. Add custom outcome checks when needed.
3. Run a separate relay with verifier, worker count and product checks. It registers the publication queue. Match other leaders' declarations and schedules. Exclude broker credentials from APIs.
4. [Consume each fact](#consume-an-event) transactionally. Preserve links to required work for recovery.

Before enabling writers [check the deployed delivery settings](architecture/messaging.md#verify-delivery-before-enabling-writers). Expect zero publications on rollback, one obligation after replay and one effect per consumer after redelivery. Commit proves obligation, ACK proves stream acceptance and subscriber records prove completion.

### Send transactional email

| Requirement | Assembly |
| --- | --- |
| Local enqueue | Attach producer at startup. Create delivery and job in the winning transaction or roll back. New key per deliberate resend |
| Local send | Resend or SMTP worker with source access check, transactional preparation and private credentials |
| Independent subscriber | Inbox producer and remote worker using generated RPC. Expire from event time. Validate returned identity and current eligibility |
| Recover acceptance or confirm recipient-server arrival | [Tracked local Resend delivery](operations/resend-delivery.md) with both queues and a signed endpoint for verification and replay comparison |
| Show progress | Enable profile status projection. Authorize resource before original delivery key lookup |
| Act on delivery | Commit the effect or obligation in the tracked worker's transaction callback |

Keep one sequence of [migration snapshots](decisions/011-postgres.md#reusing-platform-sql) per database. Install River, worker rights and delivery table. Verify schema, grants and product data. Local production adds application enqueue and delivery grants. Subscriber production adds inbox verification and worker delivery creation rights.

* **Identity.** Save stable key, source kind and UUID, template version and deadline. Commands replay saved results. Redelivery checks inbox receipts. Different events reusing a key must match source and template and preserve expiry.
* **Recovery.** Final deliveries may outlive jobs. Pending deliveries require runnable work. Missing, parked or terminal jobs block reuse pending [recovery](architecture/messaging.md#quarantine-lost-final-delivery-and-transactional-redrive). Never replace jobs for uncertain sends.
* **Rendering.** Reuse frozen inputs and saved references on retries. Recheck eligibility and render for the authorized address. If permission lapses, cancel delivery with a brief, safe reason. Retry temporary lookup failures. Register and test subject, plain text and HTML together with representative data. Deploy dual-version readers first. Keep templates through retries, rollback and recovery. Unknown versions fail delivery.
* **Submission.** End transactions before provider or relay calls. Use the earliest source, delivery or transport deadline. SMTP rechecks expiry after potentially slow setup. Only the current queue attempt may finalize a refusal or cancellation. Preserve confirmed acceptance across shutdown. Ordinary Resend windows start at queue creation even for remote sends and can expire before first submission. Tracking starts at first authorization and checks original parameters locally.

Queue acceptance proves only the obligation. Timeouts cannot retract mail. Lost SMTP replies may yield two copies with one message ID. Choose a transport and assign responsibility for [exhausted or uncertain sends](operations/README.md#mail-acceptance-and-duplicate-risk).

### Consume an event

Choose the [ordering rule](architecture/messaging.md#ordering-and-mixed-release-evolution) first. Apply each distinct mileage segment in any order. Update dashboard totals conditionally from newer full snapshots. Sequential workflows require gap recovery and a resume point.

1. Add inbox schema to [ordered migration history](decisions/011-postgres.md). Select worker role and inbox verification. Grant and check product writes separately. Add River only for queued follow-ups.
2. Assign one stable identity and durable pull consumer per effect. Replicas share durable and receipt history. Fix one handler or select by configured identity across subscriptions.
3. Decode expected subject through the shared envelope. Preserve identity and validate payload. Commit decision and mandatory jobs or publications in the supplied transaction. The subscriber elects the receipt winner, retries and acknowledges after commit.
4. Live duplicates check receipts. For [transactional redrive](architecture/messaging.md#quarantine-lost-final-delivery-and-transactional-redrive), reuse the handler and register additional checks for decisions or work that receipts alone cannot prove. Handle concurrent commits.

| Observation | Return |
| --- | --- |
| Completed decision, deliberate refusal or older snapshot | Success after required consequences |
| Payment after expiry | Success after recording any compensation obligation |
| Malformed, unsupported or contradictory fact | Corresponding permanent error for quarantine |
| Outage or missing predecessor | Error for rollback. Arrange repair if retries cannot close the gap |

Verify records after reversed facts, duplicates and same-ID conflicts. Preserve the winner. Interrupt required work and verify receipt rollback. Try another consumer of the same subject first. Only the intended handler may close the case.

### Receive signed notifications

For a [Stripe test payment](operations/stripe-test.md) use the dedicated receiver and notice worker for verification, projection, replay comparison, intent lookup and inquiry.

Fix account, environment and subscription in trusted settings across key rotation. Expose only the signed route. Separate verification and receipt permissions from payment and sending rights.

Use **shared intake** when the provider supplies event time and accepts HTTP 200 for recorded conflicts. Your product must support pausing pending work for review. Signature time establishes delivery freshness. Use it as event time only if the provider guarantees they coincide.

Pass only the commit reserve to shared intake. It caps the database operation even without a host deadline and preserves time for one response under a tighter request deadline. Reject settings that leave no work time. A lost commit confirmation leaves acceptance uncertain.

Supply a verifier, minimal versioned projection and comparison rule. Migrate receipts and grants. Register webhook jobs on every maintenance leader before traffic. [Verify signature and envelope](decisions/004-contracts.md#event-evolution) on the bounded body before checking subscription.

| Verified event | Shared intake |
| --- | --- |
| Outside subscription, even with a known ID | Return 200 without a database lookup |
| Subscribed, but event time or compatible projection unavailable after verification | Return a retryable failure |
| New supported event | Commit receipt and one River job together, then return 200 |
| Same source, ID and type with identical bytes or equivalent same-version projections | Return 200 without changing the receipt or job |
| Same source and ID, different supported type or conflicting projection | Record the variant for [operator review](operations/webhook-redrive.md) and return 200. Block pending work and preserve completed decisions |

Keep original projections readable through recovery. Operators may authorize another attempt or close a reviewed case. Only workers apply queued effects. Obtain external evidence before the runner locks the receipt and verifies the attempt. Recheck local binding. Completion or blocking commits changes, required publication, receipt decision and job completion together. For pending evidence, commit progress or a hold before retrying. Keep the receipt pending. Transaction errors take precedence. Choose final-attempt policy.

For **custom intake** without event time or with different response, conflict or pending-work rules, use the bounded reader and verifier directly. Own conflict evidence and review. Short local effects without network calls can commit with the receipt.

For example, a courier can commit a known shipment's receipt and job together, returning 202. Compare signed body digests on replay. Return 202 for identical bytes or 409 for changed bytes under the same ID, leaving the original job eligible.

On either path exclude provider payloads from jobs. Key business facts separately. Two event IDs can report one delivery, so commit delivered status and one shipment-keyed bonus together.

### Accept and settle a payment

Use a dedicated database, one payment per reservation and stable provider references. Repeat charges after decline, subscriptions, partial payments and refunds need another obligation model.

Choose one topology before release. Local settlement commits terminal fact and local consequences. Event settlement also commits publication binding and job. Supply the publication contract so the relay verifies facts and maintains reconciliation as River leader.

* **Accept.** The producer checks table shape, receipt key and reservation uniqueness before traffic. Bind Stripe to the approved account at startup and check access on readiness. Authorize before validation or intent comparison. In the winning transaction authorize reservation, recheck ownership and price and compute dispatch deadline. Keep token and deadline outside receipts. Preserve both on authorized replay. Reservation uniqueness alone cannot recover replies.
* **Execute.** The generic executor may submit one charge on the first authorized attempt. After dispatch authorization, retries only check status by the original payment reference. Supply identity, amount and currency for verification without database queries. Hold reservations on missing replies or empty lookups. Use specialized executors for multistage authorization and the [Stripe profile](operations/stripe-test.md) only in test mode.
* **Interpret the reply.** Distinguish an accepted request, an attempted charge and a confirmed result. A provider decline such as insufficient funds needs a charge identity and reason. Insufficient evidence means the result is unconfirmed. Report a missing record separately from a record with incomplete evidence. Neither permits another charge.
* **Settle.** Use one plan for direct replies, polling, periodic or targeted reconciliation and signed notifications. Apply consequences once per new terminal fact. Roll back changes and publication together on error. Record external obligations in PostgreSQL. Keep network calls outside transactions.

| Need | Action |
| --- | --- |
| Lost acceptance | Retry identical key and intent |
| Current settlement | Read owner state without exposing provider evidence |
| Provider recovery | Reconcile original payment ID. Never recharge |
| Missed confirmation | Recover immutable publication with original event ID |

### Call a provider

Decide whether mail acceptance suffices. [Tracking delivery to an individual recipient](operations/resend-delivery.md) links authorized attempts to provider messages via send replies or matching signed events. Only delivery events prove arrival at the recipient's server. Separate notification and sending rights. Reconcile evidence before retry or declaring delivery.

At assembly attach one managed HTTPS endpoint per origin and trust profile before opening any database pool. Supply a trusted base address without query or fragment delimiters, explicit trust (`system` or PEM file), positive timeout in milliseconds, byte limit and developer-defined diagnostic component name. Assembly validates addresses, loads trust and registers idle connection cleanup with the process. Adapters own credentials and routes. User-selected destinations require separate access policy.

Before dispatch reserve local completion time once. Skip dispatch on exhaustion. Use that context through validation. Workers can omit HTTP reply reserves under their own deadline.

* **Direct HTTP.** Build a standard rate request with path and query. The endpoint's complete read returns status and bounded body together, closes the body and discards incomplete replies. Check status and decode fully. Valid first objects can hide damaged endings.
* **Provider SDK.** Supply the same base address and client. Verify every request uses them, honors cancellation, closes bodies and leaves retries to the owner. Test partial replies. Resend treats SDK success with a valid message ID as acceptance evidence only. Body completeness and delivery remain unproven.

Use the standard client for headers or partial response status. Close every body. For custom header limits supply the restricted client a transport with required TLS and proxy settings. Transfer ownership through registration that releases resources even on failure. Standalone processes may own clients and close idle connections after use.

Map failures to safe categories in adapters. Exclude raw errors, URLs, credentials, contents and provider responses from diagnostics. Lost replies leave effects unknown. Check provider key, content and retry window rules before repeating writes. One call can send multiple times ([ADR 012](decisions/012-runtime.md)).

### Optional TypeScript client

With Node and npm, run `just generate-typescript <openapi.yaml> <client.d.ts>` and use generated paths with `openapi-fetch`. Regenerate on contract changes. Generator and compiler installs are temporary. Go builds and checks need no Node. Run `just check-typescript` with local Docker against example HTTP services.

Before sending, persist caller, tenant, intent, key, first attempt time and original replay deadline together. Use shared status and problem code classification. Recheck identity and remaining window before each resend, even after waits or restarts. New clients cannot extend old deadlines. Stop automatic recovery if timing evidence is missing. Once known, read the resource link. Preserve retry stops across sign-ins.

Products own secure storage, authentication and wait budgets. Match verified identity and token to one login and API origin to tenant. Exclude credentials and payment tokens from logs and persisted state. Generated types check only at compile time. Reject money outside JavaScript’s safe integer range or use exact representations throughout.

## 4. Morning handoff checklist

Demonstrate the user journey, including recovery. Say what the product reused, which rules it supplied, what the host still owns and which boundaries remain unverified.

Before declaring a backend ready for frontend integration and deployment ([ADR 007](decisions/007-release.md)), deliver:

* Valid, up-to-date OpenAPI (and Protobuf) contracts verified against regenerated bindings.
* Service-local SQL migrations, least-privilege role grants, and runnable configuration templates.
* Working liveness and readiness probes, redacted structured logs, and standard OpenTelemetry metrics matching the portable alert rules.
* Falsifiable unit and integration tests exercising real transport, storage, and failure paths (including unknown commit outcomes and graceful shutdown).
* Parameterized non-root container build inputs and operator recovery guidance for irreversible side effects.

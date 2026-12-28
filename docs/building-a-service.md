# Building a service

[Product vision](vision.md) · [Architecture](architecture/README.md) · [Pattern studies](patterns/README.md) · [Technology stack](technology.md) · [Decisions](decisions/README.md)

Use this guide and the platform packages with a coding agent. Start with one action. Who may perform it? What must commit together? How can the caller recover a lost reply? The examples verify these guarantees.

**Start at Layer 2** for standard API, worker and migration workflows. Use Layer 1 directly for distinct semantics, such as a reservation with a unique business key or a transport with its own shutdown protocol.

## 1. Start from one shared platform copy per product

Copy the full platform, parameterized container build and deployment/observability templates **once** at the product root. Set your Go module path ([ADR 003](decisions/003-distribution.md)). Never duplicate the platform per service.

Each binary links only what it imports. A file worker writing to PostgreSQL can omit HTTP, gRPC, caching and messaging entirely, including their infrastructure, migrations and credentials. Keep unused packages for later or delete them.

When moving a service, update default configuration paths, Go imports, OpenAPI mappings and Protobuf package and output settings. Copy selected generator templates and resolve paths from the contract directory. Delete derived bindings, regenerate from product contracts and verify a clean second pass produces identical files. Verify the module outside the original workspace without local replacements. Check each binary's dependencies and start it with only its role's credentials.

For Protobuf, **check each product contract explicitly in CI**. Without a directory, `check` and `check proto` search only `examples/`, `tests/integration/` and `internal/platform/`. A passing check can cover just the platform envelope.

Copy the `dev/generate` command without the repository tests and install Buf and the Go plugins used by your template. Keep `buf.gen.yaml` beside the contract's `api/` directory and dedicate `gen/` or `internal/gen/` to its Go bindings. Run from the product root with your own path.

```sh
go run ./dev/generate check proto loyalty/events/api
```

The check regenerates into temporary storage and leaves the product untouched. Review unexpected files before removing them. To create or refresh bindings, run `go run ./dev/generate generate proto loyalty/events/api` and repeat the check.

## 2. Select capabilities by topology

Choose by what must survive commit. A single-transaction PostgreSQL importer needs only a pool and separate migrator. It can skip HTTP, queues, brokers and identity providers.

| Product need | Platform bricks and tools to wire |
| --- | --- |
| External HTTP API | OpenAPI contract + standard HTTP server bindings, hardened HTTP server brick, strict JSON decode and RFC 9457 problem responses, structured logging, optional OTLP telemetry |
| Recover a result after a lost reply | Business uniqueness or a stored receipt in the same transaction. Define which requests are equivalent and check current read access on replay |
| Finish work later in the same service | Enqueue a River job alongside the business change and run a worker with its own database role. Decide what to do if retries run out |
| Generate a small downloadable report in the background | Use the [bounded export command and worker](architecture/exports.md). Choose the source snapshot, access rules, file format, byte limit and lifetime |
| Accept a signed provider notification | Mount a separate operation with the provider verifier and transactional intake. The product binds verified objects to local owners and decides what the evidence proves |
| Multi-service synchronous calls | Protobuf contracts, mTLS unary gRPC server and deadline-budgeted peer client. Use Layer 2 delegation for calls on a user's behalf |
| Notify another service reliably | Store the event identity, destination and encoded bytes in the transactional outbox. Give a separate relay the JetStream publishing credentials |
| React independently to a fact | Use a durable JetStream consumer. Commit the inbox receipt, local decision and any required follow-up together before acknowledging. Add River only for queued follow-up work |
| Maintain the latest state | Consume complete snapshots and atomically accept only newer revisions. Define how to handle contradictory snapshots at the current revision |
| Accumulate independent changes | Apply each unique fact once in the inbox transaction. Reconcile with the source if completeness matters |
| Require every transition in sequence | The product owns predecessor checks, recovery of gaps and progress after restart. Choose a [delivery contract](architecture/messaging.md#ordering-and-mixed-release-evolution) before publishing |
| End-user sign-in | OIDC/OAuth2 Bearer verification for APIs and browser OIDC sessions for web apps, wired through the server's fail-closed auth boundary |
| Overlapping public reads | Share bounded local loads across equivalent requests. Add Valkey only for small projections that may lag behind a commit |
| Private attachments | [Bounded uploads, authorized downloads and optional cleanup](#private-files). The product owns permissions, confirmation and expiry in PostgreSQL |
| Read a finite response from a configured provider | [Attach a managed HTTPS endpoint](#call-a-provider) and supply the provider's routes and response rules |
| [Send transactional email](#send-transactional-email) | Local mail producer or independent mail subscriber, versioned templates and a separate sending worker |
| Common external SaaS (payments and other providers) | Thin provider adapters over official SDKs or standard protocols with explicit delivery and reconciliation rules |

**Choose one settlement mode per Payments database** and match its migrator and worker. Use `local` to record payment facts. If Inventory needs outcomes, use `events` to commit each fact with its publication job and run the relay. Workers and relays verify the mode before starting River. Only the release owner chooses for an [existing database](operations/README.md#payments-settlement-mode).

[Assemble one subscriber](#consume-an-event) per independent reaction. Preserve its logical identity across scaling and broker generations.

Before release, test the binaries on a fresh database. Trace a successful payment to a confirmed reservation. Replaying the retained event must leave it confirmed with one inbox receipt. Even during rollback, every potential River leader must recognize all retained job kinds and schedule payment reconciliation ([ADR 005](decisions/005-delivery-profile.md)).

### Private files

Use the [private attachment workflow](architecture/attachments.md) for small, nonempty files with known length and SHA-256. Use a private, never-versioned bucket. Keep status and replay available during storage outages. Use the storage adapter directly for other transfer or publication guarantees.

1. Reserve an immutable object key, length and digest with the product record. Recover it by business key or receipt. Separate client filenames from storage keys.
2. Mount the HTTP workflow once with server limits, transfer limits and a final write budget. Keep admission limits separate so lowering them preserves prior reservations.
3. Load the upload target with one authorized query. Repeat it under lock at finalization and record acceptance only if the workflow requires a write. Keep transfers and storage calls outside transactions.
4. Choose when to publish. The download handler repeats your authorized read after file verification. Status and committed replay should require only PostgreSQL.
5. For expiring reservations, expose terminal keys and next deletion times through a writable view. Register cleanup with the product expiry transaction, preview count and permissions check. Start with [preview and recovery checks](architecture/attachments.md#cleanup-and-late-writes).

Before release, simulate a lost upload success reply, mid-transfer revocation and a write after deletion. Verify decision recovery, zero unauthorized bytes and eventual cleanup.

### Choose what can expire

Workers retain all finalized jobs. Keep publication originals and acknowledgements for recovery. Check [the last use of each record](architecture/messaging.md#when-can-evidence-expire), including investigations and restores, before assigning a cleanup owner and approving a finalization cutoff per expirable kind.

Delete through a separate operator pool. [Preview](operations/README.md#retention-and-cleanup) one queue and kind under deadline, then explicitly execute at most one batch. The product schedules runs and records progress. Orders can prune completed draft checks after commit reconciliation. Payments can prune completed inquiries once payment and provider evidence suffice for review. Browser prunes expired sessions through its application pool. None requires a live worker or broker.

## 3. Assemble each executable in four steps

Choose the smallest profile covering your resources. Use server, process and configuration packages directly for custom lifecycles.

| Executable | Starting package | Product supplies |
| --- | --- | --- |
| Loopback HTTP or public HTTPS without PostgreSQL | `httpapi` for routes alone, `managedhttp` for extra settings, clients or public HTTPS | Routes and any required peers |
| Local or public HTTPS API with PostgreSQL | `pgapi` | Database role, routes, write budgets and schema/access checks |
| Authenticated PostgreSQL API or browser site | `bearerapi` or `browserapi` | Permissions or account policy and storage checks |
| Unary RPC | `peerapi` for local calls, `pgpeer` for a database owner | Methods, permitted callers and required access |
| River worker | `jobs` or the selected delivery adapter | Job registrations, business checks and preparation of extra clients |
| Release migration | `postgres/migrate` | Migration sources, roles and postconditions |

1. **Define contracts first.** Write OpenAPI for external HTTP clients and server bindings, and Protobuf for RPCs and versioned events ([ADR 004](decisions/004-contracts.md)). Generate bindings with standard tools. Never hand-edit output.
2. **Define storage and privileges.** Own the schema, expand first and grant least privilege ([ADR 011](decisions/011-postgres.md)). For locally queued mail, use the local migration profile to install River and verify both roles. Workers complete deliveries. Subscribers creating deliveries need a separate profile.
3. **Choose a runner.** Runners load strict configuration, redact diagnostics and handle signals ([ADR 012](decisions/012-runtime.md)).
   * Loopback HTTP needs a service name, default configuration path and route registration. Handlers receive configured limits. Use minimal HTTP for routes alone, managed local HTTP for product settings, telemetry export or shared resources such as outbound clients. Neither requires a database or identity provider.
   * For public HTTPS without PostgreSQL, supply managed public HTTP with a startup deadline, certificate, key, routes and required dependencies. Public endpoints lack caller authentication. Protected routes require an identity profile even with TLS.
   * For a [Bearer API](#protect-an-api-with-bearer-tokens), managed HTTPS with or without PostgreSQL handles identity trust and registers your protected operations.
   * For local or public HTTP with PostgreSQL, add product settings, select a role and mount routes on the supplied pool. Declare standard write budgets once and reuse them at execution. Startup checks schema then access. Readiness repeats only access checks. Dedicated readers name one view for grant checks and still verify projection shape. Additional access checks must pass too.
   * A [portal](architecture/delegated-portals.md) publishes only selected operations over protected HTTP with managed peers. RPC-only owners check permissions for their methods. Dedicated sources can use [read access to a single projection](operations/reader.md).
   * For [service-to-service RPC](#call-another-service-as-a-workload), select workload permissions and mark each peer required or optional on opening. The process owns cleanup either way. Local gateways may start with a required peer down but fail readiness. Optional outages can degrade individual responses without failing readiness. Use the [delegated profile](#delegate-one-unary-rpc-on-behalf-of-a-user) for user calls.
   * For a [browser application](#sign-in-with-a-browser-session), supply account policy, public origin and provider. The runner protects every product route and manages sign-in, session cookies and sign-out. Size the body limit for product commands. Provider logout has a separate limit.
   * Prepare local material before connecting. Assign each resource one owner. On direct open, immediately register cleanup, then access checks for required dependencies. Managed HTTPS and PostgreSQL runners check these before listening and on readiness. Use each check's context because startup ends before serving. The runner stops admission, drains handlers and waits for autonomous work before closing clients or pools. Exit on failed drain. Never defer client cleanup outside the runner.
4. **Bind operations to policy.** Register protected JSON routes with required scopes and authorization. Policy admits callers before parameter binding. The typed adapter uses that caller, normalizes the bound operation key and strictly decodes within route and server limits. For PostgreSQL use the standard problem handler with a domain fallback to report uncertain commits even on timeout. Supply the operation and success writer. Write each response once.

### Build the first HTTP operation

Keep OpenAPI and generator settings together in the service's `api` directory. Generate models and standard Go HTTP bindings. For Bearer, select the shared template and declare scopes per operation. Copy the HTTP generation tool and selected template with the platform. Install the generator and run from the product root with your service directory.

```sh
go run ./dev/generate generate http services/orders/api
go run ./dev/generate check http services/orders/api
```

An explicit directory selects one contract in any layout. Check every published contract. Automatic discovery covers the template's source roots.

| Operation | Start with | Supply in the product |
| --- | --- | --- |
| Public HTTP | Standard generated registration on the runner's multiplexer with the platform binding error handler | Public operations and input rules |
| Bearer HTTP | Generated registration and protected route policies. Registration installs the binding error handler | Scopes and the permissions of a verified caller. Reuse the same policy for registration and the handler |
| Read by identifier | Direct handler with the path-only check | Canonical identifier, visibility and response |
| [List](architecture/get-and-cursor-pagination.md) | Strict query check for optional single values, or path-only check for page headers. Use the paginated read for an opaque continuation | Current visibility, filters, order, position, binding and limits |
| Keyed command | JSON or bodyless command adapter. Both reject unexpected queries and validate the bound key | Intent, [write and recovery](#recover-a-write-by-key), success response and domain errors |

Strict JSON checks representation. Validate required fields, ranges and combinations before execution. Distinguish omission from explicit zero in input types where needed.

Compose the PostgreSQL receipt and database error handler once with the product fallback. Preserve uncertain commit recovery instructions even on caller cancellation. Use the standard safe response for unknown failures. The product chooses whether to deny or conceal missing or inaccessible resources.

### Extend a process configuration

Embed profile settings inline in root YAML. River includes PostgreSQL and optional telemetry. Custom worker schemas can expose settings explicitly and omit telemetry. Prepare local credentials before opening the pool. Use ordinary assembly when registrations need only the pool and validated settings.

Strict decoding checks file shape. Only the root validator runs, even if inherited. For product rules, define a root validator and explicitly validate nested settings. Runners always enforce infrastructure requirements. Validate without I/O using fixed component, field and reason labels. Test valid settings and rejection before clients open, including direct typed launches where used.

Use lowercase DNS names, bracketed IPv6 and nonzero decimal ports without leading zeros. JetStream requires one TLS target such as `tls://broker.internal:4222`. Configure path-style S3 endpoint, signing region and bucket separately. Buckets occupy one path segment and may end in numbers (`archive.2026`). Providers decide validity and availability.

Mount configuration, credentials and trust bundles as operator-controlled regular files. Replace atomically. Length checks catch some partial writes but can miss in-place edits. The single-line reader strips one line ending from passwords and tokens, preserving surrounding spaces. Validate token format separately. Bound binary reads for fixed-size keys. Trust bundles verify peers. Supply a separate certificate and private key for local identity. [Rotate mounted material](operations/README.md) by replacing instances with overlapping trust.

Size admission, concurrency and pools for the bottleneck, counting overlapping replicas, workers, maintenance, migration and operator connections. Keep telemetry and shutdown hooks at process boundaries. Exclude secrets and personal data from diagnostics.

Custom lifecycle hooks must preserve both runner handoffs.

* **Worker startup.** Signal success synchronously once before waiting for shutdown. This ends the startup budget and determines cleanup error reporting. On startup failure return the error without signalling.
* **RPC shutdown.** Drain notification is synchronous even on aborted startup. Record the absolute deadline, signal dependent work to stop and return immediately. Wait outside the callback. Waiting inside or reentering shutdown blocks the transition.

### Choose the smallest server profile

| What the service owns | Starting point |
| --- | --- |
| Loopback HTTP routes only | Local HTTP server. Choose managed local HTTP when it also owns clients or exports telemetry |
| Public projection in PostgreSQL | HTTPS with a reader pool and a check for the projection |
| Commands on behalf of an API caller | Bearer HTTP with an application pool. Use the protected portal profile when a separate RPC service owns the data |
| Browser sign-in and sessions | Browser site with account lookup and current access checks |
| A private service method | Workload-authenticated unary RPC. Choose the PostgreSQL runner when the process owns the pool |
| A private method acting for a user | Delegated unary RPC with the owner's method permissions and current resource checks |

Use the protected OpenAPI template. Declare scopes independently per operation and in service policy. Validate the full set at registration. Reuse the policy's verified actor in the typed command adapter, which rejects unexpected queries, validates keys and limits bodies. Check current resource rights at read or write time.

### Protect an API with Bearer tokens

Configure the provider's [access token profile](decisions/004-contracts.md) with one HTTPS issuer, explicit system roots or private CA bundle, requesting client and API audience. Test a real access token from that client. Browser login tokens and opaque tokens cannot substitute. The process handles discovery, [signing key rotation](operations/README.md) and readiness. Warm replicas can stay ready with usable cached keys.

Copy the Bearer generator profile and template together. Install the profile beside the contract as the standard generator configuration. Adjust nested template paths. Give each operation a unique ID and explicit `bearerAuth` with nonempty scopes under OpenID Connect or OAuth. Regenerate HTTP bindings.

Return generated registration and matching policies per document. Exclude owner-only extensions from portal contracts. The process checks every operation against policy and enforces all scopes before product authorization and parameter binding. PostgreSQL-backed Bearer APIs also check any service-wide scope before routing, even on unknown paths.

Use the verified caller if the owner's query checks issuer and subject. Resolve an actor first for account or membership lookups. Owners enforce current tenant and resource access even on replay. Test mounted routes with valid access, one missing scope and a different tenant.

Reserve a distinct exact path outside Bearer authentication on the PostgreSQL API. The notification handler must verify the provider signature before acceptance.

### Sign in with a browser session

For HTTPS with local PostgreSQL accounts, mount a Go HTTP multiplexer behind the browser runner's session authentication. Authorize tenant, object and action using the verified account ID in context. Never forward cookies downstream. Generate the frontend from both browser and product OpenAPI contracts. The runner owns authentication routes.

**Account binding.** Look up the active account by exact issuer and subject at login and on every protected request. A directory needs only lookup. Forbid missing rows, empty IDs and explicit denials. Return storage errors separately. Rebinding the identity invalidates old access.

Run self-registration only after token verification and before login lookup, never on session checks. Handle repeated and concurrent first logins safely. Effects can survive session write failure or concurrent provider logout. Include one-time effects only with independent guarantees. Blocking denies access until lifted. Re-enabling the same account can restore unexpired sessions.

**Provider setup.** Register the public HTTPS origin and contract URLs for callback, signed-out return and backchannel. Require fresh session IDs after logout and explicitly typed, session-specific logout notifications. Supply provider CA roots, client ID and secret. Request an audience and one product scope together only for required login access-token checks. Set attempt, idle and absolute lifetimes. Share the active binary cookie key and rotation keys across replicas. Follow [rollout and rotation rules](decisions/004-contracts.md#browser-sessions-and-delegation-failures) before changing attempt windows or retiring keys.

**Storage.** Migrate session schema then application grant. Enable session verification alongside product checks in the release migrator. Run as the application role. Supply product access checks for startup and readiness. The runner adds session checks. Schedule [bounded cleanup](operations/README.md#retention-and-cleanup) even after empty previews.

**Browser flow.** Serve the public origin root through a separate frontend or the optional home handler, which exposes only exact root reads. Sign-in and provider sign-out return there. Navigate to login and submit provider sign-out by same-origin form. Session reads select the view without extending idle time. Protected requests refresh activity up to the absolute deadline. Keep reads free of business effects.

| Browser observation | Product response |
|---|---|
| Session read succeeds | Show the current account |
| Session read returns 401 | Offer sign-in |
| Account check returns 403 | Explain the denial and offer local sign-out |
| Session read returns 503 | Keep the session and allow retry |
| Local sign-out succeeds | Clear private UI state. Provider sign-in may still be active |
| Provider sign-out starts or is interrupted | Local sign-out happens first. Check the local session if uncertain. Never promise that all provider sessions ended |

**Login checks.** Mount the site with an isolated migrated database and the platform test identity provider. It supports login, callback pauses and signed logout. Test access and refusal, disable the provider mid-run, verify account blocks still apply and try the old cookie after sign-out. Verify redirects and cookies with the real provider before release.

### Choose what to observe

Pass request context through calls and structured logs. The platform records duration, status, trace correlation, transport spans, authentication failures and pool observations. Add events or metrics for distinct product questions, such as capacity refusals.

Managed HTTP, PostgreSQL-backed RPC and workers can export traces and metrics. Set trusted OTLP collector address, CA bundle and sampling ratio once per process. Disable export locally without a collector. Final flush shares the shutdown deadline. Missing traces cannot establish commit outcome.

Each documented outcome needs a stable public code shared by access logs, traces and metric labels. Never derive it from requests, IDs or errors. Use standard technical responses and reserve product codes for actionable decisions.

### Keep credentials out of diagnostics

Log a stable event name, operation reference and bounded outcome. Keys and group names pass through verbatim. Naming a string `access_token` provides no masking. Give credential types safe structured representations. Formatting, field extraction or serializing enclosing maps can bypass them. Never log entire requests, provider responses or arbitrary errors.

Check responses, logs, spans and metrics for a synthetic credential and verify a useful field survives. Platform helpers capture structured logs and record telemetry with production views. Serialize tests replacing global providers or the default logger.

Optional CodeQL checks need both the log check and model pack. Models resolve local paths against the scanned module. Update moved packages, model product credentials and test a deliberate leak in a disposable copy. Services run independently of CodeQL ([ADR 006](decisions/006-observability.md)).

### Prepare a database for a new service

**Release command.** Keep `deploy/postgres.sql` beside the platform. Supply database name, runtime roles and one embedded sequence of numbered migrations. For business tables alone, select `app` and include tables and grants without platform snapshots. Check keys, columns and access. Share single-role table declarations with readiness. Use custom checks for multi-role tables, views and domain invariants.

**Snapshot selection.** Copy `dev/migrations.sh`. For validation include `.squawk.toml` and install Goose and Squawk. Request all new database features together from the module root. This example combines receipt verification and local mail production.

```sh
bash dev/migrations.sh add cmd/migrate/migrations receipts mail-app
bash dev/migrations.sh check cmd/migrate/migrations
go run ./cmd/migrate --plan
```

| Migrator profile or check | Features to add | Snapshot order |
| --- | --- | --- |
| Application receipts | `receipts` | Receipt schema and application rights |
| Browser sessions | `sessions` | Session schema, then application grant |
| Worker inbox | `inbox` | Inbox schema and worker rights |
| River worker only | `jobs-worker` | River installation and worker rights |
| Application job producer | `jobs-app` | River, then application enqueue grant |
| Mail application producer | `mail-app` | River, application enqueue, deliveries, application delivery grant |
| Mail worker producer | `mail-worker` | River, deliveries, worker delivery grant |
| Export application producer | `exports` | River, application enqueue, exports. Add `receipts` for the command profile. |

Each invocation appends shared prerequisites once. Here receipts precede River, which precedes queue grants. Review owner, roles, files and checks in the plan. Commit snapshots with the product. Preserve released files across upgrades. Append only missing steps or forward fixes in one version sequence across inputs.

**Local Docker test.** Call `db := postgrestest.Start(t, "./cmd/migrate")` relative to the test package. The helper builds the migrator, reads its plan, provisions fresh loopback PostgreSQL with TLS and SCRAM and runs that binary with only migrator settings. Runtime logins get passwords and access after verification. Supply only `db.App` to the application pool and `db.Worker` to the worker pool when declared. After writing, rerun the release on the same data with `db.Migrate(t)`. Test cleanup removes the container and temporary files.

**Prepare data outside the application.** Use the application pool for actions a user can take. For protected data, borrow `control := db.MigratorConn(t)` in the test. This separate connection uses the disposable database's migrator role and closes at test cleanup. For example, insert a member through it, register a device through the application, then delete the membership through the test connection. Retry with another device and check the committed rows from the test connection. Keep the SQL in the product and pass only runtime credentials to the service.

Use explicit cluster provisioning for several databases or for faults that require cluster privileges, such as disabling a login. Keep operator access confined to those tests.

**Deployment.** Operators provision logins and credentials, run as migrator and grant initial runtime access only after checks pass. Provision optional readers separately. Verify missing and excess grants fail even without pending files.

An exhibition editor needs one transaction to change a reviewed title, record a receipt and queue a notice. Visitors need only the public projection. Only the mail worker gets sending credentials. It rechecks eligibility. Render both plain text and HTML.

### Choose what readiness promises

List required operations per executable. Invitation resend needs sending-limit updates. Creation alone does not. Orders accepts a primary defaulting to read-only transactions for authorized replay and checks receipt lookup. Standbys remain ineligible.

Verify full schema and grants at release. Share single-role table declarations. Migration rejects missing or excess grants, including to other roles or `PUBLIC`. Startup and readiness check only required operations. At startup verify result types, validated constraints for required values and command conflict targets. Plan complex writes without execution. Omit historical queue scans from probes. Reserve custom builders for distinct transports such as a signed receiver without health routes. Wire their startup and readiness checks explicitly.

Register required job dependencies with handlers. Startup and readiness check them alongside process resources. Keep optional remote checks on readiness if outages permit startup. Workers may bind diagnostics before accepting work. Bind under startup context and check readiness under each probe context. Readiness can begin when the job client starts or subscriber opens its iterator. Carry the startup budget on the process context and bound each stage within it.

Supply SQL for real projections, locks and effective column privileges. Use a boolean SQL expression with the writable primary check for commands or primary read check for authoritative reads. Dedicated readers also verify restricted role and view grants. Exercise the projection without rows to catch missing columns.

For standard receipts, wrap product access and optional schema checks once per working pool. Startup verifies layout, constraints, immediate key uniqueness and insert plan. Startup and readiness verify writability, insert grants and replay query. Export commands already cover their whole pool, including shared commands.

Skip receipt checks when business records prove outcomes. For write outages, combine receipt lookup with required reads and current authorization. Reuse queue, delivery and messaging checks. Share the probe deadline and working pool. Release each connection before acquiring another. Checks cannot guarantee later commits.

Check required worker operations. By default a managed worker tests only connectivity and session profile before launch. Borrowed pools follow the owner's connection policy.

### Choose the display read path

Start with direct reads. Measure per-replica overlap before sharing loads and result reuse before adding Valkey. Compare success latency, refusals, SQL, writes and readiness. Read directly after writes and for decisions requiring current data.

For displays that tolerate lag, define public fields, validation, lifetime and access. Scope loads and copies by environment, service, source and history, format, tenant, visibility, locale, object and every other result input. Exclude personal fields and reader credentials. Authorize before decoding protected input. Check any lookup permission before calling the view. The view checks delivery once per reader before disclosing even absence. Explicitly allow unconditional delivery only for permanently public data ([ADR 008](decisions/008-cache.md)).

Size for cold caches across overlapping replicas. Where possible, keep display slots below HTTP concurrency and pool-wide loads below display slots. Loads cover only projection queries. Budget separately for each reader's admission and disclosure checks, writes, direct reads and readiness. One connection permits one optional load without reserve. One HTTP slot also leaves no reserve. Limits bound occupancy but cannot guarantee admission or prevent locks.

Share one source per pool at startup. Per-view sources multiply allowances. Reserves always leave at least one display load. Limit participants separately per view. Readers leave independently. The process owns unfinished work and waits at shutdown.

Normalize equivalent inputs to one comparable key. Encode namespace and key together with the platform component encoding. Store and validate the same identity in the value. Concurrent typed key collisions fail closed. Later hits rely on product validation.

Attach the cache once with standard command timeouts. Leave enough shared load time after lookup for a source read during outages. Fills use remaining time. Budget separately for final access checks and response.

Grant only `GET` and `SET` in the display namespace. Let copies expire. Writes leave warm copies intact and older reads can fill after commit. Bypass sharing and caching for fresh revisions. Recheck revocable grants at delivery even after source authorization.

Use immutable keys and projections. Structs and arrays may nest values, but pointers, slices and maps let readers change shared results. Set a positive lifetime in whole milliseconds. Each replica admits and coalesces independently.

### Choose what to limit

**Concurrency.** Every admitted HTTP request, including replay, holds a slot until handler return. Full or draining servers return 503 before authentication. Readiness needs a slot. Liveness bypasses admission.

**Attempts.** If one caller measurably slows others, use a token bucket library per operation and verified identity. Never trust client identity headers or idempotency keys as identity.

| Budget | Key |
| --- | --- |
| Member within a team | Operation, tenant and account |
| Whole team | Operation and tenant |
| Before account lookup | Operation and the verified token's issuer and subject |
| Calling service | Operation and authenticated workload identity |

After membership checks, try taking a token without waiting. On exhaustion return 429 before body or receipt reads. Authorization still costs work. Validation failures and successful replays still spend admitted tokens.

To protect account lookup, check earlier and document precedence. Authentication (401) and required scopes (403) come first. Then 429 can precede membership denial (403).

Each replica can start or restart with a full bucket. Attempt limits guarantee no capacity share. Strict shared ceilings require assessing cross-replica coordination. Server admission and business rules apply even without attempt limits. Display caching affects neither.

### Call another service as a workload

Use protected unary RPC under service authority. A storefront may read stock, checkout may also reserve it and monitoring may probe readiness. Certificates grant no user rights. The owner authorizes tenants, objects and actions.

**Owner.** Register generated services on the supplied gRPC server. List exact client DNS identities in deployment and grant generated methods per identity in the product. Share grants only for identical rights. All admitted workloads may probe readiness, even without business methods. Startup rejects unlisted peers and grants for absent or streaming methods. Registration grants nothing. Delegated owners grant readiness separately.

Choose standalone for stateless owners. For PostgreSQL use an application write budget or [a dedicated reader projection](operations/reader.md). Readers check grants at startup. Exercise required access with a small query at startup and readiness. Reuse the startup write budget in commands. Leave work time beyond commit and response reserves.

**Caller.** At assembly attach one process-owned connection per destination and trust profile through shutdown. Keep the generated client. Use the request client when you owe a response and the worker client for jobs. Require peers only if outages prevent readiness. Local gateways may start during outages. Protected startup checks require access before serving. Exclude optional peers and decide [when a read may be omitted](architecture/delegated-commands.md#when-may-a-read-be-omitted) per operation.

**Identity.** Checkout can dial `10.2.0.15:8443`, expect `inventory.internal` and present `checkout.internal` to the owner. Telemetry aliases carry no authority. Provision explicit CA files and certificates with exact lowercase DNS names and correct client or server usage. Matching two allowed identities is ambiguous. Roll processes after file replacement. Connection setup alone cannot prove readiness.

**Verification.** Use disposable certificates on the service test server. Call one method with allowed and denied clients. Test the readiness-only identity too. Verify [evidence of refusal or uncertain commit](architecture/delegated-commands.md#who-decides-whether-a-command-ran) over the transport. Retain the original key throughout recovery.

### Delegate one unary RPC on behalf of a user

Expose HTTP directly if one owner controls contract and data. Use a [delegated portal](architecture/delegated-portals.md) for a separate service acting for the caller. Use service RPC for workload authority alone.

At startup bind a separate generated client per owner to one address, TLS name and audience. Require portal issuer discovery with a token endpoint. Verify only the intended owner can present that TLS identity. The process handles readiness, drain and cleanup. Choose [evidence required for a delegated command](architecture/delegated-commands.md) before mapping failures.

For writes, HTTP timeout must exceed portal response plus owner write reserves. RPC timeout must exceed the owner reserve. Measure both under load. Slow exchange can exhaust the remaining HTTP budget shared with RPC.

Use the same typed JSON adapter as direct routes, with the portal's policy. Pass admitted scopes and normalized key to delegated writes. Reuse keys only for the same operation. Return call errors unchanged for policy translation. Define only promised business rejections. Use delegated reads for queries and write semantics for any possible commit.

Validate each success, such as a matching object or usable new ID. Layer 2 exchanges tokens, isolates outgoing metadata, makes one logical call and validates the reply. Invalid reads mean bad gateway. Invalid write confirmations leave outcomes unknown.

Owners list methods per workload and user scopes per business method. Share requirements across entry points. The delegated guard requires every scope before handler entry. Resolve the verified user to a product principal and check current resource access before acting or disclosing results or mismatches.

Read timeouts return 504. For write timeouts return 504 only if the client provably stopped before dispatch or the owner confirmed nothing committed. Otherwise return 500 with `outcome_unknown`. Refusal settles only this attempt. Translate failures using credential expiry and dispatch evidence recorded at managed call return. For other semantics compose Layer 1 exchange, reserve, peer client and server policy directly.

After a lost reply or unknown outcome, check any known resource. Confirm key scope and retention before repeating the same operation, user, key and parameters. Replay may create an uncommitted resource. After an office transfer the same Booking key can create a second reservation. Stop automatic recovery and reconcile with the owner on denial, uncertain scope or window, or unusable success.

Before rollout verify clocks, trailers and intermediary retries. Correlate by trace, stage, operation kind, public code and evidence source. Exclude tokens, raw metadata, keys and personal data. Roll back the portal alone while contracts and decisions remain compatible. Preserve records, receipts, pending work and original keys without mass replay.

### Choose the transaction boundary

| What the caller needs | Start with |
| --- | --- |
| Current data from a single query | Read directly through the pool with the request context |
| Atomic work with a caller-owned deadline | Use the transaction helper with session limits or the longer write limits |
| A request that commits on success and rolls back on error | Bind the write budget to the request timeout and pool during assembly, then use the operation's update callback |
| A saved response chosen before the business change | Use the standard receipt command and supply the winning change and replay authorization |
| A business record that already establishes the winner | Use the explicit write path when a successful replay should roll back tentative changes |

Pass request context directly to update or receipt commands. Both reserve response and commit time. For explicit writes create one operation context before lookup and use the supplied work context for SQL. Keep every change and enqueue in one transaction. Reacquiring inside callbacks risks single-connection exhaustion or partial commits.

**When must permission hold?** Routes admit callers. Data owners check verified tenant, object and action rights.

* **At read time.** Include permission in the object query when statement snapshots suffice. Reads may finish during revocation.
* **Through commit.** To make revocation wait, take a [shared lock on the membership row](operations/reader.md#membership-locks) in the winning callback's transaction before business writes. Earlier checks leave a gap.
* **On replay.** Check current rights to the original object before revealing results or mismatches. Standard receipts use the same check on lookup hits and insert races. Use the supplied connection or transaction. Ordinary reads suffice for snapshot visibility. Notes requires edit permission for recovery and checks membership before edit lookup.

Apply the PostgreSQL HTTP or RPC adapter before mapping business errors. Unknown commits outrank timeouts and cancellation even on the same error. Without recovery keys, require independent evidence before retry.

### Recover a write by key

Share one write budget across startup validation and execution. Leave positive work time after response, commit and any portal response reserves. Direct transactional signed notifications use their own commit budget.

Choose the smallest record that proves the decision.

| Product constraint | Execution path |
|---|---|
| Business record proves the decision or the database generates the result during mutation | Transact directly. Keep one authoritative receipt and resolve concurrent attempts under one key. |
| New ID or predictable revision | Give the typed JSON command a cheap candidate, winning change and replay check. Return the runner's result. Replay may replace the candidate. |
| Preparation needs database time, locks or authorization before interpreting original intent | Use explicit transaction preparation and receipt decoding. Keep preparation free of business effects. |
| Fresh decision requires a remote read | Look up and authorize saved decisions first. Release the connection before calling, reserve persistence time and arbitrate competing writes locally. |

Scope keys to tenant, caller and operation. Define operation, saved status, intent and response format versions together. Share success status with the HTTP writer. Define equality explicitly. Use value equality only for unambiguous representations. Preserve [readability across releases](architecture/conditional-editing.md#retention-and-release).

Validate shared input rules before lookup. Only the elected writer checks reviewed revision, feature availability and quota. Protect mutable permissions and object access through commit. Commit receipt, quota, business changes and required work atomically. Ordinary refusals leave fresh keys unused. Persist refusals that must bind keys.

Choose obligations at assembly. Local mail producers register delivery and queue checks for startup and readiness. Supply delivery identity, template and deadline. Create both delivery and job or roll back. For independent subscribers, producers record publication jobs instead. Subscribers verify duplicates against their inbox before acknowledgement. Keep broker and provider calls outside transactions and credentials with their users.

Replay identically on lookup hits and lost insert races. Validate saved responses and current object access before comparing intent. Skip feature and quota checks. Products define intent fields. Exclude rollout settings. Save deferred work choices, versions and inputs at acceptance. Workers honor them and recheck deadline and eligibility each attempt.

Concurrent inserts may wait within the database budget. Return `409 idempotency_in_progress` only with evidence the matching operation is running. Lock timeout alone is insufficient.

Keep receipt lookup available when refusing new work. Attempt limits and overload can still delay it. After a lost reply or `500 outcome_unknown`, neither 429 nor 503 settles earlier writes. Bound waits and retry only the original request and scoped key within a confirmed window. Current admission applies if nothing committed. Stop and [reconcile](decisions/004-contracts.md#client-recovery) on unknown or expired windows or possible receipt loss after restore.

**Choose one source per gradual rollout.** The product decides. Without a rollout, no extra configuration is needed.

* Use strict startup YAML for infrequent changes when replicas may disagree during replacement, as in [Invitations](operations/release.md#invitation-resends). Default new features to off.
* If no new command may commit after confirmed closure, have every writer lock the same product record in PostgreSQL through commit. Close admission by updating that record.
* For managed segments or percentages, consider a provider SDK that evaluates locally by team. Define how long a snapshot remains usable. Replicas can disagree.

If a required rollout source is unavailable, refuse new work with `503 dependency_unavailable` and keep replay independent of that source.

### Save a reviewed revision

Key notifications by accepted edit ID so later saves create separate obligations. Use exhibition ID for current recipient lookup. Retain the accepted version for notices describing the original change.

Use standard receipts for stable tenant and caller UUIDs when results can be prepared before mutation. Include target, reviewed revision and proposed change in intent. **Only the winning write checks revision.** Earlier checks could reject successful retries. Receipts confirm saves. Reread for current state.

Notes transacts directly in PostgreSQL. Edit history is its sole receipt. Each save advances one revision. For stale edits keep the draft, review current state and submit a fresh decision and key. See [Conditional editing and recovery](architecture/conditional-editing.md) for permissions, retention and upgrades.

Protect the invariant shared by competing writers. Booking enforces room exclusivity across reservations because each reservation has its own identity. Services without conditional edits need no additional infrastructure.

### Distinguish replay, repair and a new request

| Caller intent | Product decision | Durable effect |
| --- | --- | --- |
| Recover an invitation or resend after a lost reply | Check access to the saved invitation and compare the original recipient for creation or invitation ID for resend | Return the original result without consuming another resend slot or queuing mail |
| Ask for another invitation email | Use a new key for the bodyless resend operation in the local mail profile | Commit the receipt, resend slot, delivery and job together |
| Repair a failed send | Reconcile provider evidence and check the remaining delivery window | Keep the original delivery identity and provider key |
| Repeat a reservation through a different transport | Resolve the same customer and office, recheck room access and compare the room under the original key | The reservation itself records the decision. Only the winning insert queues a confirmation |

Invitations configures one team ID. Check membership before binding. In the resend transaction verify the creator retains read and invite rights and invitation access.

Disabled resends return 403 before quota checks. When enabled, allow one new resend per invitation per minute, starting immediately after creation. Occupied slots return 429. Neither refusal consumes the key. Authorized replay returns the original 202 in either mode. The minute limits acceptance independently of receipt retention and mail delivery.

Use the bodyless adapter for keyed requests without payloads. Keep generated routing and authorization, validate resource ID and map results once. Publish extensions only to clients of executables mounting them.

Identical content cannot identify separate actions. Commit explicitly and report lost commit replies as uncertain. Without replay keys reconcile before resubmitting.

### Verify a write and its recovery

Mount routes with the application pool on an isolated migrated database. Run startup checks. Keep a separate control connection and disable workers and cleanup. Locate signed request, write barrier and lost reply helpers from the product root.

```sh
go doc -all ./internal/platform/identity/bearer/bearertest
go doc -all ./internal/platform/postgres/postgrestest
go doc -all ./internal/platform/web/webtest
```

1. **Issue a local token.** Match test issuer, client and audience across handler and token. Supply route groups, subject and scopes. Grant database access under that issuer. Define method, target, unquoted UUID key and optional JSON once. Build fresh requests per attempt. Verify missing credentials and insufficient scopes leave no effects.
2. **Lose the first HTTP reply.** Give the loopback helper the protected handler and a fresh request. It captures the response, waits for one normal return and requires client disconnect. Relative targets use HTTP. Use HTTPS for a real loopback TLS handshake. Direct calls cannot prove TLS.
3. **Check before retry.** Compare captured status and resource ID with a consistent control snapshot. Count all rows before checking links. Expect one invitation, its receipt, one pending delivery and one available job targeting it for local mail. Repeat the authorized write within the window. Compare response and full snapshot including job IDs.
4. **Prove contention on a fresh key.** Supply bounded context, application pool, control connection, table, handler and two fresh requests. The concurrent HTTP helper prepares separate sessions and observes both blocked at the PostgreSQL table barrier before release. Check replies in request order and committed effects. Use the barrier directly outside HTTP. For row guarantees lock that row and observe its blocking chain separately.
5. **Revoke access.** Retry with the valid token. Verify refusal, no saved data disclosed and unchanged effects.

Losing HTTP replies preserves database acknowledgement. For uncertain commits, proxy a dedicated database connection and pause commit replies. The proxy sees only withheld bytes. Confirm commit independently before disconnecting. Missing rows during execution cannot prove rollback. Resuming keeps the proxy available. Shutdown closes all proxied sessions and waits for completion. Stop and reconcile on lost access or uncertain windows.

Start a worker to check execution and a real broker to check redelivery. Loopback and a simulated provider exercise local recovery. Verify production ingress and provider guarantees separately.

### Make background work recoverable

Use delayed jobs for single deadlines and periodic scans for maintenance. If every period matters, record owed and completed periods for catch-up. Reuse mail, export, webhook or publication workflows when their guarantees fit.

1. **Describe jobs once.** Set stable kind and fixed queue in River insertion defaults, both available on zero-value arguments. Reuse them for registration, scheduling and selective cleanup. Pass profile-selected queues explicitly everywhere.
2. **Commit obligations.** Select queue migration and producer grant. Attach the producer to the process and writing pool for startup and readiness checks, adding product grants. If replays must survive lost enqueue rights, check those rights only on new writes. Insert in the business transaction with request fields such as due time. Propagate errors to the transaction owner. Include reservation revision and schedule a new check on each renewal.
3. **Choose effects.** For short local writes register a transaction function and confirmation read. Recheck revision and deadline during mutation. Define proof of resolution after lost commit replies. For external effects use River and reconcile provider evidence before repeating uncertain work. Plan for exhausted attempts.
4. **Assemble workers.** Start with the PostgreSQL jobs command. Prepare extra clients through custom configuration. Register handlers, queue concurrency and product access checks. Add local diagnostics as needed. Failed readiness may leave workers accepting jobs. Mail and export workers can share one registry in either order. The default shutdown budget covers a full attempt. Set any override once per process, allowing time after cancellation for the longest confirmation or delivery update.
5. **Check every potential leader.** Before enabling writers share one [maintenance plan](architecture/messaging.md#starting-a-worker) with all workers and relays covering retained kinds, queues and schedules. Decode old arguments through rollout and recovery. Test leader turnover, successful change and rollback. Choose [what can expire](#choose-what-can-expire) separately.

Use the local queue unless independent subscribers need the fact. Then follow the [publication and subscription guide](#publish-and-consume-a-business-fact).

Persist links to required follow-ups and check them on duplicate recovery. Write full snapshots conditionally. Recover gaps when every revision matters. Verify authoritative facts against recorded publications before sending or redriving original bytes.

Use the resource for status if it identifies one request. Tickets creates a [separate export](architecture/exports.md) per snapshot run. Receipts identify original runs, exports record decisions and queues track attempts. File expiry preserves success.

Attach the protected export command with filter, equality rule and current authorization. Commit receipt, export and job together. Limit admission only for new work. Use owner-scoped status and download reads. Hide links without download rights. Register a snapshot writer and hold permission through worker publication.

Limit each attempt's publication rights. New claims supersede old ones. Check decisions and live claims before reconciling missing or terminal jobs. Reproducible files permit this approach. Charges require provider evidence before retry.

### Publish and consume a business fact

Give each versioned subject a typed Protobuf contract. Share a pure check of domain agreement with envelope entity, revision and causal link across writer, relay and reader. Keep destinations with producer and relay so readers need no queue import.

1. **Record the occurrence.** Attach the route at assembly. Commit the winning change with its typed payload, entity and occurrence time. The writer allocates a fresh ID unless the decision already owns one. In that case encode with that ID and enqueue the original in the transaction. Propagate errors for rollback. Recover lost replies by command receipt.
2. **Choose evidence.** Check route and contract for informational notices. For facts authorizing downstream decisions, store the returned publication reference and any variable destination with the decision. Supply event ID, job ID and digest lookup for relay comparison. Use custom verification to match actual values to stored outcomes.
3. **Separate the relay.** Supply verifier, worker count and product access checks. The relay registers its publication queue. Match other database leaders' retained job declarations and schedules. Exclude broker credentials from the API.
4. **Apply the fact.** Assign each independent reaction a durable subscription and stable identity. Pair contract decoder and transactional effect. The inbox commits receipt, one effect for matching deliveries and required follow-ups before acknowledging.

Before releasing writers, [check the deployed delivery settings](architecture/messaging.md#verify-delivery-before-enabling-writers). Expect no publication after rollback, one stored obligation after command replay and one local effect per logical consumer after redelivery. Producer commit proves obligation acceptance. Broker acknowledgement proves stream acceptance. Verify completion in subscriber records.

### Send transactional email

Start with the product decision and the evidence it needs.

| Requirement | Assembly |
| --- | --- |
| Queue one email with a successful command | Attach the local mail producer at startup and call it in the winning transaction. Propagate any error. Give a deliberate resend a new delivery key. |
| Send from the same database | Use the local Resend or SMTP worker. Supply the source access check and transactional preparation, keeping credentials with the worker. |
| Send from an independent subscriber | Use the inbox mail producer and a remote worker with a generated RPC client. Base expiry on the event time so delays cannot extend it, and check the returned identity and current eligibility. |
| Recover lost acceptance from a signed event or confirm arrival at a recipient's server | Use [tracked local Resend delivery](operations/resend-delivery.md). The worker handles both queues and the signed endpoint supplies verification and replay comparison. |
| Display progress | Opt into the mail status projection for the chosen profile. Authorize the business resource and use its original delivery key. |
| Act on delivery | Supply a local transaction function to the tracked worker. Record the business effect or its durable obligation in that transaction. |

Keep one ordered sequence of [migration snapshots](decisions/011-postgres.md#reusing-platform-sql) per database. Both profiles install River and verify the delivery schema and role grants; add checks for the product's own data.

| Who creates the delivery | Snapshots after queue installation | Verification |
| --- | --- | --- |
| Application | Queue worker rights, delivery table, application grants for queue and delivery | Local mail producer profile |
| Independent subscriber | Queue worker rights, delivery table, inbox and worker delivery grant | Worker producer profile with inbox verification |

Assign each authorized send a stable key, source kind and UUID, versioned template and deadline. Commands replay saved results. Redelivery checks inbox receipts. Different events may reuse keys only for identical source and template, retaining the deadline. Final deliveries can outlive jobs. Pending deliveries require runnable jobs. Missing, parked or terminal work prevents reuse and keeps [recovery](architecture/messaging.md#quarantine-lost-final-delivery-and-transactional-redrive) open. Never replace a job to resolve an uncertain send.

Retry preparation with saved source and template references. Freeze required inputs, recheck eligibility and render the saved version for the authorized address. Cancel lost permission with a brief safe reason. Retry temporary lookup failures. Register subject, plain text and HTML together. Test representative data. Deploy dual-version readers before new producers. Retain old templates through retries, rollback and recovery. Unknown versions fail delivery.

End the transaction before contacting provider or relay. Bound sends by the earliest delivery, source or transport deadline. SMTP setup can overrun, so the client rechecks before submission. Timeouts cannot retract accepted mail. Ordinary local and remote Resend workers also count from queue creation. Jobs can expire before first send. Tracking starts the provider window at first authorized attempt and checks original parameters locally. Queue acceptance proves only a recorded obligation. Lost SMTP replies can yield two copies with one message ID. Choose transport and assign responsibility for [exhausted or uncertain sends](operations/README.md#mail-acceptance-and-duplicate-risk).

### Consume an event

Choose the [ordering rule](architecture/messaging.md#ordering-and-mixed-release-evolution) before coding. Mileage requires every distinct segment even out of order. Dashboards can ignore older full totals. Sequential workflows need missing history and a resume point.

1. **Prepare storage.** Add inbox schema to [ordered migration history](decisions/011-postgres.md). Select worker role and inbox verification in the migrator. Grant and verify product writes separately. Add River only for queued follow-ups.
2. **Bind one effect.** Assign a stable name and durable pull consumer per independent effect. Replicas share durable and receipt history. Use a fixed handler for one subscription or build the selected handler with configured identity for several.
3. **Decode and decide.** Decode the expected subject through the shared envelope, preserve identity and validate payload. Use the supplied transaction for the decision and mandatory jobs or publications. The subscriber handles receipt election, retries and acknowledgement.
4. **Plan recovery.** If receipts alone cannot prove results, register a decision or required work check alongside the effect. Handle concurrent commits. Reuse the handler for [transactional redrive](architecture/messaging.md#quarantine-lost-final-delivery-and-transactional-redrive).

| What the handler knows | What to return |
| --- | --- |
| Decision complete, including a deliberate refusal or an older snapshot | Success after saving any required consequences |
| Payment arrived after a reservation expired | If compensation is required, save that obligation in the transaction before returning success |
| Malformed data, unsupported contract or contradictory fact | The corresponding permanent error so the original enters quarantine |
| Temporary dependency failure or missing predecessor | An error so the transaction rolls back. Arrange recovery if a retry alone cannot close the gap |

Check product records after two reversed facts and a duplicate original. Conflicts under one identity must preserve the winner. Interrupt required follow-up and verify receipt rollback. Try recovery with another consumer of the same subject first. Only the intended handler may close the case.

### Receive signed notifications

For a [Stripe test payment](operations/stripe-test.md) use the dedicated receiver and notice worker for verification, projection, replay comparison, intent lookup and status inquiry. For new subscriptions follow the steps below.

Fix account, environment and subscription in trusted configuration across key rotation. Expose only the exact signed operation externally. Give the receiver verification keys and receipt permissions. Reserve payment initiation and mail sending for outgoing executors.

Use the shared intake if the provider supplies the event time and accepts HTTP 200 for a recorded conflict. The product must also be able to pause pending work for review. The signature timestamp establishes delivery freshness. Use it as the event time only if the provider guarantees they coincide.

Supply the verifier, a minimal versioned projection and its comparison rule. Install the receipt schema and role grants as service migrations. Register the webhook job type with every maintenance leader before admitting traffic. The intake verifies the bounded body and commits a new receipt and one River job together. HTTP 200 acknowledges delivery. Only the worker applies the business effect.

* **Replay.** Supported events with the same source, ID and type match on identical body bytes. For different bytes, the intake compares projections of the same version using your rule. A match leaves the original receipt and job alone.
* **Conflict.** If the same source and ID carry a different supported type or a conflicting projection, the intake records the new variant for [operator review](operations/webhook-redrive.md) and returns 200. It blocks a pending receipt and leaves a completed decision intact. Keep the original projection readable through recovery.
* **Subscription.** Verified events outside the subscription get 200 without a database lookup, even for a known ID. If the verifier identifies a subscribed event but cannot supply a compatible projection or event time, the intake returns a retryable failure.

Obtain external proof before the transaction. The attempt runner locks the receipt and verifies the current job attempt. Recheck local binding, apply product policy and choose completion, blocking or retry. Completion and blocking commit changes, required publication, receipt decision and job completion together.

For pending evidence, save progress or a hold and request retry after commit. The runner keeps the receipt pending. Transaction errors take precedence over retry. Products decide final-attempt behavior.

If the contract lacks an event time or requires a different response or treatment of pending work, use the bounded body reader and verifier directly. The product owns conflict evidence and review on this path. For a short local effect with no network calls, commit it directly with the receipt.

For example, a courier service can commit a receipt and one job together for a known shipment, then return 202. On retry, compare the signed body digest with the stored digest. Return 202 for identical bytes or 409 for changed bytes under the same ID, leaving the first delivery eligible to run.

On either path, keep jobs free of provider payloads. Give the business fact its own unique key. Two event IDs can report the same delivery, so commit the delivered status and a single bonus keyed by shipment together.

### Accept and settle a payment

Standard assembly assumes a dedicated database, one payment per reservation and provider lookup by stable reference. Charging again after confirmed decline, subscriptions, partial payments and refunds require another obligation model.

Choose one settlement topology per database before release.

* **Local settlement** commits the terminal payment fact and any same-database product consequence together.
* **Event settlement** commits fact, publication binding and job together. Supply the profile's contract so the relay verifies publications against recorded facts and maintains reconciliation as River leader.

Use the payment producer to check table shape, receipt key and reservation uniqueness before traffic. Bind Stripe to the approved account at startup and check access on readiness. Exclude tokens and dispatch deadlines from receipts. Authorize before validation and replay comparison. In the winning transaction authorize the reservation, recheck ownership and price and compute dispatch deadline. Replay checks current access and preserves original token and deadline. Reservation uniqueness alone cannot recover lost replies.

Share one settlement plan across execution, reconciliation and signed notifications. Apply same-database consequences once with each new terminal fact regardless of source (direct reply, polling, periodic or targeted reconciliation, signed notification). Errors roll back both changes and publication. Record external follow-ups in PostgreSQL. Keep network calls outside.

For status lookup by reference use the generic executor. After dispatch authorization only inquire about status. Include expected identity, amount and currency for adapter verification without database queries. Lost replies or empty lookups keep reservations held. Use provider-specific executors for multistage authorization and the [Stripe profile](operations/stripe-test.md) only in test mode.

| Caller or operator need | Action |
| --- | --- |
| Lost the acceptance reply | Repeat the original idempotent command with the same key and intent |
| Check whether the payment settled | Read the owner payment state without exposing internal provider evidence |
| Provider recovered after an outage or uncertain result | Request targeted reconciliation for that specific payment identifier; never start a second charge |
| Downstream consumer missed confirmation | Recover the original immutable publication with its event identity |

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

Before declaring a backend ready for frontend integration and deployment ([ADR 007](decisions/007-release.md)), deliver:

* Valid, up-to-date OpenAPI (and Protobuf) contracts verified against regenerated bindings.
* Service-local SQL migrations, least-privilege role grants, and runnable configuration templates.
* Working liveness and readiness probes, redacted structured logs, and standard OpenTelemetry metrics matching the portable alert rules.
* Falsifiable unit and integration tests exercising real transport, storage, and failure paths (including unknown commit outcomes and graceful shutdown).
* Parameterized non-root container build inputs and operator recovery guidance for irreversible side effects.

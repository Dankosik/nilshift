# Building a service

[Product vision](vision.md) · [Architecture](architecture/README.md) · [Pattern studies](patterns/README.md) · [Technology stack](technology.md) · [Decisions](decisions/README.md)

Use this guide and the nilshift platform packages to build a backend with a coding agent. Start with one user action and decide who can perform it, what must commit together, and what the caller can do after a lost reply. The examples verify these guarantees across the platform.

**Start at Layer 2.** Use the platform's process runners and workflow helpers for standard APIs, workers and migrators. Use individual Layer 1 bricks when the product needs different semantics, such as a reservation whose business key already enforces uniqueness or a transport with its own shutdown protocol.

## 1. Start from one shared platform copy per product

Copy the full platform library, parameterized container build, and deployment/observability templates **once** into the root of the new product repository and set the product's own Go module path ([ADR 003](decisions/003-distribution.md)). Never duplicate platform code inside individual microservices.

Each executable inside the product repository imports only the platform packages it actually needs. Because Go links only imported packages into each binary, a narrow service (such as a worker writing parsed files to PostgreSQL) carries zero bytes, runtime dependencies, migration requirements, or credentials from unused bricks like HTTP, gRPC, caching, or messaging. Unused platform packages can remain on the shelf for future services or be deleted cleanly when the product does not need them.

When moving a service, update its default configuration paths as well as Go imports, OpenAPI import mappings and Protobuf package and output settings. Copy any selected generator templates and resolve their paths from the product's contract directory. Remove derived bindings and regenerate them from the product's contracts. A second clean generation should produce identical files. Verify the module outside the original workspace without local replacements. Check each executable's dependencies and start it with only the credentials for its role.

For Protobuf, **check each product contract explicitly in CI**. Without a directory, `check` and `check proto` search only `examples/`, `tests/integration/` and `internal/platform/`. A passing check can cover just the platform envelope.

Copy the `dev/generate` command without the repository tests and install Buf and the Go plugins used by your template. Keep `buf.gen.yaml` beside the contract's `api/` directory and dedicate `gen/` or `internal/gen/` to its Go bindings. Run from the product root with your own path.

```sh
go run ./dev/generate check proto loyalty/events/api
```

The check regenerates into temporary storage and leaves the product untouched. Review unexpected files before removing them. To create or refresh bindings, run `go run ./dev/generate generate proto loyalty/events/api` and repeat the check.

## 2. Select capabilities by topology

Start with what must survive a successful commit. A file importer that finishes its work in one PostgreSQL transaction needs a pool and a separate migrator. It can run without an HTTP listener, queue, broker or identity provider.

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

**Choose one settlement mode per Payments database.** Run the matching migrator and worker. The `local` profile records a payment fact. When Inventory depends on payment outcomes, choose `events` to commit the fact and publication job together and run the relay. Workers and relays check the database mode before starting River. Only the release owner can select the mode for an [existing database](operations/README.md#payments-settlement-mode).

For each independent reaction, [assemble one subscriber](#consume-an-event). Keep its logical identity stable when changing worker counts or broker generations.

Exercise the selected binaries on a fresh database before release. For event delivery, follow a successful payment through to a confirmed reservation and replay the retained event. The reservation must stay confirmed with a single inbox receipt. Every potential River leader must recognize all retained job kinds and schedule payment reconciliation, including during rollback ([ADR 005](decisions/005-delivery-profile.md)).

### Private files

Use the [private attachment workflow](architecture/attachments.md) for small, nonempty files with a known length and SHA-256. Prepare a private bucket that has never been versioned. Keep the API available for status and replay during a storage outage. Use the storage adapter directly for workflows with different transfer or publication guarantees.

1. Reserve an immutable object key, length and digest with the product record. Recover the same reservation through a unique business operation or a receipt. Keep client filenames separate from storage keys.
2. Attach the HTTP file workflow once during API assembly. Supply the server limits, final database write budget and transfer limits. Keep admission separate so reducing the size of new files preserves previous promises.
3. Use one authorized query to load the upload target and repeat it under lock during finalization. Ask the workflow whether the current record needs a write. Only then record acceptance. Keep the transaction out of body transfer and storage requests.
4. Decide when to publish. Supply the authorized read query to the download handler. It repeats the query after verifying the file. A status read and a replay of a committed decision should need only PostgreSQL.
5. If reservations expire, expose terminal keys and their next deletion time through a writable database view. Register the cleanup worker with the product's expiry transaction, preview count and permissions check. Start with [preview and recovery checks](architecture/attachments.md#cleanup-and-late-writes).

Before release, lose a successful upload reply, revoke read access during transfer and let a late write arrive after deletion. Verify the original decision remains recoverable, no unauthorized bytes escape and a later pass removes the abandoned file.

### Choose what can expire

Start with [the last use of each record](architecture/messaging.md#when-can-evidence-expire). Workers retain all finalized jobs. Keep publication originals and acknowledgements available for recovery. For each kind that can expire, choose a cleanup owner and approve a finalization cutoff after accounting for investigations and restores.

Use a separate operator pool for deletion. [Preview](operations/README.md#retention-and-cleanup) one queue and kind under a deadline. An explicit execution removes at most one batch. The product supplies the schedule and records progress. Orders can retire completed draft checks after commit reconciliation. Payments can retire completed inquiries when the payment and provider evidence cover review. Browser prunes expired sessions with its application pool. These operations need no running worker or broker.

## 3. Assemble each executable in four steps

Choose the narrowest process profile that owns the resources you need. Start in the corresponding platform package. Use the individual server, process and configuration packages directly when the application needs a different lifecycle.

| Executable | Starting package | Product supplies |
| --- | --- | --- |
| Loopback HTTP or public HTTPS without PostgreSQL | `httpapi` for routes alone, `managedhttp` for extra settings, clients or public HTTPS | Routes and any required peers |
| Local or public HTTPS API with PostgreSQL | `pgapi` | Database role, routes, write budgets and schema/access checks |
| Authenticated PostgreSQL API or browser site | `bearerapi` or `browserapi` | Permissions or account policy and storage checks |
| Unary RPC | `peerapi` for local calls, `pgpeer` for a database owner | Methods, permitted callers and required access |
| River worker | `jobs` or the selected delivery adapter | Job registrations, business checks and preparation of extra clients |
| Release migration | `postgres/migrate` | Migration sources, roles and postconditions |

1. **Define wire contracts first:** Write OpenAPI schemas for external HTTP routes (for both frontend client generation and server bindings) and Protobuf schemas for inter-service RPCs and versioned events ([ADR 004](decisions/004-contracts.md)). Generate wire bindings with standard tooling and never hand-edit generated output.
2. **Define storage and privileges.** For durable state, supply service-owned schemas, expand-first migrations and least-privilege grants ([ADR 011](decisions/011-postgres.md)). When the application queues mail, use the local mail migration profile to install River and verify both roles. The worker can complete deliveries. A subscriber that creates deliveries needs a different profile.
3. **Choose a process runner.** The runner owns strict configuration loading, redacted diagnostics and signal handling ([ADR 012](decisions/012-runtime.md)).
   * For loopback HTTP, supply the service name, default configuration path and route registration. Handlers receive the configured limits. Choose the minimal runner for routes alone. Choose managed local HTTP for product settings, telemetry export or shared resources with a lifetime such as an outbound client. Neither profile requires a database or identity provider.
   * For public HTTPS without a database, choose managed public HTTP with a startup deadline, certificate and key. Register ordinary routes and required dependencies. Public endpoints have no caller authentication. For protected routes, choose the identity profile even when the server already uses TLS.
   * For a [Bearer API](#protect-an-api-with-bearer-tokens), choose the managed HTTPS process or its PostgreSQL counterpart. Both own identity trust and register the protected operations you return.
   * For local or public HTTP with PostgreSQL, extend the runner's configuration with product settings, select the database role and mount routes using the supplied pool. Declare every standard write budget at assembly and reuse it for execution. Return a schema check for startup and an access check for the operations this application needs. The runner calls the checks in order and repeats only the access check on readiness. A dedicated reader names its single view instead of implementing grant checks. It still checks the shape of the projection. Any additional access check must also pass.
   * For a [portal](architecture/delegated-portals.md), publish a contract containing only the selected operations. Use a protected HTTP process with managed peer connections. An owner that serves only RPC checks the permissions of those methods. A dedicated source can run with [read access to a single projection](operations/reader.md).
   * For [service-to-service RPC](#call-another-service-as-a-workload), select the workload permissions and attach each peer as required or optional when opening it. Both choices transfer cleanup to the process; local gateways may start while a required peer is down while readiness reflects that outage, and optional dependencies can degrade individual responses without withdrawing the service. For calls made on behalf of a user, use the [delegated profile](#delegate-one-unary-rpc-on-behalf-of-a-user).
   * For a [browser application](#sign-in-with-a-browser-session), choose the account policy, public origin and provider. The browser runner protects all product routes and handles sign-in, session cookies and sign-out. Size the product body limit for product commands. Provider logout has its own limit.
   * Prepare local material before connecting. Give each resource one owner. When opening a resource directly, register cleanup immediately, then register an access check if the dependency is required. Managed HTTPS and PostgreSQL runners check required dependencies before listening and again on readiness. Always use the current check's context. The startup context ends before serving. The runner stops admission, drains handlers and waits for autonomous work before it releases clients or closes the pool. A failed drain requires process exit. Never close those clients in an outer deferred call.
4. **Connect each operation to its policy.** For a protected JSON command, register the generated route with the action's required scopes and authorization check. The policy admits the caller before parameter binding. The typed adapter uses that policy's caller, normalizes the bound operation key and strictly decodes the body within the route and server limits. For PostgreSQL commands, use the standard problem handler with a fallback for domain errors. This keeps an uncertain commit visible even when the underlying error is a timeout. Supply the product operation and success writer. Only one path writes a response.

### Build the first HTTP operation

Keep the OpenAPI contract and its generator configuration together in the service's `api` directory. Generate models and standard Go HTTP bindings. For a Bearer contract select the shared Bearer template and declare the required scopes on each operation. In a product copy, take the HTTP generation tool and selected template along with the platform. With the generator installed, run these commands from the product root, substituting your own service directory.

```sh
go run ./dev/generate generate http services/orders/api
go run ./dev/generate check http services/orders/api
```

An explicit directory selects one contract, regardless of the product layout. Check each published contract. Repository-wide discovery covers the template's own source roots.

| Operation | Start with | Supply in the product |
| --- | --- | --- |
| Public HTTP | Standard generated registration on the runner's multiplexer with the platform binding error handler | Public operations and input rules |
| Bearer HTTP | Generated registration and protected route policies. Registration installs the binding error handler | Scopes and the permissions of a verified caller. Reuse the same policy for registration and the handler |
| Read by identifier | Direct handler with the path-only check | Canonical identifier, visibility and response |
| [List](architecture/get-and-cursor-pagination.md) | Strict query check for optional single values, or path-only check for page headers. Use the paginated read for an opaque continuation | Current visibility, filters, order, position, binding and limits |
| Keyed command | JSON or bodyless command adapter. Both reject unexpected queries and validate the bound key | Intent, [write and recovery](#recover-a-write-by-key), success response and domain errors |

Strict JSON decoding checks the representation. Validate required fields, ranges and combinations before starting the operation. Choose input types that distinguish omission from an explicit zero when that distinction matters.

For PostgreSQL commands, compose the standard receipt and database error handler with the product's fallback once. An uncertain commit must retain its recovery instructions even when the caller has cancelled. Use the standard safe error response for unrecognized failures. The product decides when a missing or inaccessible resource warrants a denial or a concealed response.

### Extend a process configuration

Embed the profile settings inline in the root YAML structure. The River worker profile already supplies PostgreSQL and optional telemetry. A custom worker schema can expose those settings explicitly and omit telemetry altogether. Prepare local credentials before opening the pool. Use the ordinary assembly step when the job registrations need only the pool and validated settings.

Strict decoding checks the shape of the file. The loader calls only the root validator, including one inherited from an embedded profile. Define a root validator for product rules and call the checks for any nested product settings yourself. The runners enforce their infrastructure requirements even when you override the inherited validator. Keep validation free of I/O and report invalid settings with fixed component, field and reason labels. Test a valid configuration and one rejected before clients open, including direct launch with typed settings when used.

Use canonical network targets. Write DNS names in lowercase, bracket IPv6 addresses and supply a nonzero decimal port without leading zeros. JetStream requires one TLS target such as `tls://broker.internal:4222`. For path-style S3 storage, configure the endpoint separately from the signing region and bucket. A bucket occupies one path segment and can have a numeric suffix such as `archive.2026`. The provider decides whether the name is available and valid for that storage service.

Mount configuration, credentials and trust bundles as regular files under operator control. Replace each file atomically. A length check can catch a partial write but cannot detect every in-place edit. Use the single-line secret reader for passwords and tokens. It removes one line ending and preserves surrounding spaces. Validate the provider's token format separately. Use bounded binary reads for fixed-size keys. A trust bundle selects the certificates used to verify a peer. Supply a separate certificate and private key when the service must present its own identity. [Rotate mounted material](operations/README.md) by replacing instances with overlapping trust.

Size admission limits, worker concurrency and connection pools against the service's bottleneck resource. Include old and new replicas during rollout, workers, maintenance, migration and operator connections. Keep telemetry and shutdown hooks at the process boundary. Keep secrets and personal data out of diagnostics.

The standard runners coordinate startup and shutdown. When supplying your own lifecycle hooks, preserve both handoffs.

* **Worker startup.** Signal a successful start synchronously, exactly once, before waiting for the worker to stop. This ends the startup budget and determines how the runner reports cleanup failures. If startup fails, return the error without signalling success.
* **RPC shutdown.** The server delivers the drain notification synchronously, even when startup aborts. Record the absolute shutdown deadline, signal dependent work to stop and return immediately. Wait for that work outside the callback. Calling back into server shutdown or waiting in the callback prevents the server from finishing the transition.

### Choose the smallest server profile

| What the service owns | Starting point |
| --- | --- |
| Loopback HTTP routes only | Local HTTP server. Choose managed local HTTP when it also owns clients or exports telemetry |
| Public projection in PostgreSQL | HTTPS with a reader pool and a check for the projection |
| Commands on behalf of an API caller | Bearer HTTP with an application pool. Use the protected portal profile when a separate RPC service owns the data |
| Browser sign-in and sessions | Browser site with account lookup and current access checks |
| A private service method | Workload-authenticated unary RPC. Choose the PostgreSQL runner when the process owns the pool |
| A private method acting for a user | Delegated unary RPC with the owner's method permissions and current resource checks |

Use the protected OpenAPI template for Bearer operations. Declare the required scopes on each operation and independently in the service policy. Check the complete operation set when registering the contract. Reuse the policy's verified actor in the typed command adapter. It already rejects unexpected query parameters, checks the operation key and enforces the body limit. Check current resource rights where the data is read or changed.

### Protect an API with Bearer tokens

Start with the provider's [access token profile](decisions/004-contracts.md). Configure one HTTPS issuer, explicit system roots or a private CA bundle, the client that obtains the token and the API's audience. Check a real access token from the intended client during integration. Browser login tokens and opaque tokens cannot stand in for it. The process owns discovery, [signing key rotation](operations/README.md) and readiness. A warm replica can remain ready while its cached keys are usable.

Copy the Bearer generator profile and its template together. Install the profile as the standard generator configuration beside the service contract. Adjust the relative template path for nested services. Give each operation a unique identifier and an explicit `bearerAuth` requirement with nonempty scopes under an OpenID Connect or OAuth scheme. Regenerate the standard HTTP bindings.

Return the generated registration and the matching policies for each document. Keep owner-only extensions separate from the contract a portal publishes. The process checks every operation against its policy and applies all required scopes before product authorization and parameter binding. On a PostgreSQL-backed Bearer API, a service-wide scope adds a check before routing, including for unknown paths.

Use the verified caller directly when the data owner can check the issuer and subject in the query. Resolve a product actor when the operation needs an account or membership first. Keep current tenant and resource checks with the data owner, including on replay. Test the mounted operation with an allowed caller, a token missing one scope and a caller from another tenant.

Keep signed notifications on a distinct path of a PostgreSQL-backed Bearer API. Supply a handler that verifies the provider signature before accepting the event. The process reserves that exact path outside Bearer authentication.

### Sign in with a browser session

Start with the browser API runner for an HTTPS application with a local PostgreSQL account. Mount an ordinary Go HTTP multiplexer behind session authentication. Use the verified account ID from the request context and check permission for the tenant, object and action. Never forward a browser cookie to a downstream service. Keep the platform's browser OpenAPI contract alongside the product contract for frontend generation. The runner already owns the authentication operations.

**Choose how accounts join.** Look up the active local account by the exact issuer and subject at login and on every protected request. An employee directory needs only a lookup. A missing row, empty account ID or explicit denial means forbidden. Report storage failures as errors so clients can distinguish an outage from denial. Changing the account behind the same identity invalidates access through the old binding.

For self-registration, supply a separate action that runs after token verification and before the login lookup. Make it safe to repeat and safe under concurrent first logins. Its effects can survive a failed session write or a concurrent provider logout. Keep one-time business consequences out of this step unless the product independently guarantees them. A session check never runs registration. Blocking an account denies access while the block applies. Re-enabling the same account can restore access through an unexpired session.

**Configure the provider.** Register the public HTTPS origin with the callback, signed-out return and backchannel URLs from the browser contract. Require a fresh provider session identifier after logout and explicitly typed, session-specific logout notifications. Use the provider's CA roots, client ID and secret. Request an audience and one product scope together only when the product requires an access-token check at login. Configure the attempt, idle and absolute lifetimes. Share the active binary cookie key and rotation keys across replicas. Follow the [rollout and rotation rules](decisions/004-contracts.md#browser-sessions-and-delegation-failures) before changing the attempt window or retiring a key.

**Prepare storage.** Copy the browser session schema and then the application grant into the product's ordered migration history. Select session verification in the release migrator alongside product checks. Run the site as the application role. Supply its product access check for startup and readiness. The runner adds session checks. Schedule [bounded cleanup](operations/README.md#retention-and-cleanup) even when no expired sessions appear in the preview.

**Connect the browser.** Serve a public entry page at the origin root through the optional home handler or a separate frontend. Only an exact root read is public when the handler is supplied. Both sign-in and provider sign-out return there. Navigate to login and submit provider sign-out as a same-origin form. Use the session read to choose the signed-in view without extending the idle deadline. Ordinary protected requests refresh activity up to the absolute deadline. Keep reads free of business effects.

| Browser observation | Product response |
|---|---|
| Session read succeeds | Show the current account |
| Session read returns 401 | Offer sign-in |
| Account check returns 403 | Explain the denial and offer local sign-out |
| Session read returns 503 | Keep the session and allow retry |
| Local sign-out succeeds | Clear private UI state. Provider sign-in may still be active |
| Provider sign-out starts or is interrupted | Local sign-out happens first. Check the local session if uncertain. Never promise that all provider sessions ended |

**Verify a real login.** Use the platform's test identity provider with the mounted site and an isolated migrated database. It can complete login, pause at the callback or send a signed logout request. Check a permitted operation and a refused one, disable the provider while the site is running and verify that account blocking still applies. Test sign-out using the old cookie. Verify redirect registration and browser cookie behavior against the actual provider before release.

### Choose what to observe

Pass the request context through calls and structured log events. The servers already record request duration, status and trace correlation. Leave transport spans, authentication failures and pool observations to the platform. Add a business event or measurement when it answers a separate product question, such as how many reservations were declined for lack of capacity.

Managed HTTP, PostgreSQL-backed RPC and worker processes can export traces and metrics to a trusted OTLP collector. Configure export once per process with the collector address, CA bundle and sampling ratio. Leave export off for local operation without a collector. The process handles the final flush within the shutdown deadline. A missing trace cannot settle whether a command committed.

Choose a stable public error code for each documented outcome. That code also appears in access logs, traces and metric labels. Never derive it from a request, identifier or error message. Use the standard technical responses and reserve product-specific codes for decisions clients can act on.

### Keep credentials out of diagnostics

Log a stable event name, an operation reference and a bounded outcome. The logger preserves application keys and group names verbatim. It does not mask a string named `access_token`. Give credential-bearing types a safe structured log representation and keep the typed value intact. Formatting, extracting a field or serializing an enclosing map can bypass that protection. Never pass an entire request, provider response or arbitrary error to the logger.

Test the actual output with a synthetic credential and a useful field that must survive. The platform test helpers capture structured logs and record spans and metrics with the production views. Run tests that replace process-wide providers or the default logger serially. Check the response and all three signals for private values.

If adopting the CodeQL checks, copy the log check and its model pack together. Local models resolve against the product module path at scan time. Adapt them when moving packages and add sources for product credentials. Verify the check with a deliberate leak in a disposable copy. The service runs independently of CodeQL. See [ADR 006](decisions/006-observability.md).

### Prepare a database for a new service

**Start with the product's release command.** Keep `deploy/postgres.sql` alongside the platform copy. Give the migrator the database name, runtime roles and one embedded sequence of numbered service migrations. For an API with only business tables, select `app` and write the tables and their grants in that sequence. No platform snapshot is required. Add checks for keys, columns and access. Share a table-access declaration with readiness for single-role tables. Use custom checks for multi-role tables, views and domain invariants.

**Add only the selected capabilities.** Copy `dev/migrations.sh` for snapshot selection. For validation, include `.squawk.toml` and install Goose and Squawk. From the module root, request all features of a new database together. For example, an API that records receipts and queues mail for a local worker uses the mail application producer profile with receipt verification.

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

The script appends shared prerequisites once per invocation. In the example, receipts precede River. The migrator installs River before applying queue grants. Inspect the plan for the owner, roles, files and checks. Commit the snapshots with the product. Keep released files intact, even when updating the platform. For an existing history, append only missing steps or forward corrections. Keep one version sequence across any separately composed inputs.

**Exercise the release locally.** In a product integration test with local Docker, call `db := postgrestest.Start(t, "./cmd/migrate")` with the migrator directory relative to the test package. The helper builds the command, reads its plan, provisions a fresh loopback PostgreSQL with TLS and SCRAM, and runs that same binary with only the migrator's connection settings. Runtime logins receive passwords and database access after verification succeeds. Give the application pool only `db.App` and the worker pool only `db.Worker` when declared. Call `db.Migrate(t)` after a write to rerun the same release against the same data. The test owns the container and temporary files and removes them at cleanup.

**Prepare data outside the application.** Use the application pool for actions a user can take. For protected data, borrow `control := db.MigratorConn(t)` in the test. This separate connection uses the disposable database's migrator role and closes at test cleanup. For example, insert a member through it, register a device through the application, then delete the membership through the test connection. Retry with another device and check the committed rows from the test connection. Keep the SQL in the product and pass only runtime credentials to the service.

Use explicit cluster provisioning for several databases or for faults that require cluster privileges, such as disabling a login. Keep operator access confined to those tests.

**Keep deployment separate.** In a deployed environment the operator provisions logins and credentials, runs the release under the migrator role and grants initial runtime access only after checks pass. Provision the optional reader separately. Verify that missing or excess grants fail even on a run with no pending files.

For example, an exhibition editor needs permission to change a reviewed title, record a receipt and enqueue a notice in one transaction. A visitor process needs only the public projection. The mail worker rechecks the recipient's eligibility and needs its own sending credentials. Keep those credentials out of both web processes. Supply both plain text and HTML when rendering the notice.

### Choose what readiness promises

List the operations that must remain available on each executable. An invitation API that mounts resend needs permission to update the sending limit. A creation-only interface can omit that check. Orders keeps serving saved responses even when the primary defaults to read-only transactions, so it accepts that primary and checks receipt lookup. A standby remains ineligible. Authorization still applies to every replay.

Use the release migrator to verify the whole schema and grant policy. For single-role business tables, share one table-access declaration so the release migrator rejects missing or excess privileges (including grants to other roles or `PUBLIC`) while startup and readiness check only the operations that executable needs. At startup, check the subset the executable uses, including result types, validated constraints for required values and any conflict targets needed by commands. Plan complex writes without executing them. Keep historical queue scans out of recurring probes. A custom server builder owns these decisions and must connect its own startup and readiness checks. Reserve it for distinct transport contracts such as a signed receiver that exposes no health routes.

Register each required job dependency when assembling its handlers. Startup and readiness run those checks together with the process resource checks. Keep optional remote availability checks on readiness when a temporary outage permits startup. Workers can bind optional diagnostics before accepting work. Use the startup context for binding and the context of each later probe for readiness checks. The runner can report ready once the job client starts or the subscriber opens its message iterator. When composing startup stages, carry the shared budget on the process context and derive a bounded context for each stage.

Supply product SQL for the actual projections, locks and effective column privileges. Choose the writable primary check for new commands or the primary read check for authoritative reads. Both take a boolean SQL expression. A dedicated reader also verifies the restricted role and view grants. Exercise the real projection without loading rows so a missing column cannot leave the reader ready.

For commands that store standard receipts, wrap the product checks once per working pool with the command checks. Supply the product access check and any product schema check. Startup verifies the receipt layout, constraints, immediate key uniqueness and insert plan. Startup and each readiness probe verify current writability, insert grants and the replay query. The export command already supplies these checks for its pool, including when other commands share it.

Skip receipt checks when the business record itself proves the result. For recovery during a write outage, use the receipt lookup check directly alongside the required product reads and current authorization. Reuse the checks supplied by the selected queue, delivery and messaging components. Share the probe deadline and working pool across checks, releasing each connection before acquiring another. A successful check cannot guarantee a later commit.

Give a worker a check for the operations it needs. Without one, the managed worker exercises its own pool before launch. This verifies connectivity and the session profile only. A worker borrowing a pool relies on the existing owner's connection policy.

### Choose the display read path

Start with direct reads. Measure how often identical reads overlap on one replica before sharing in-flight work, and how often finished results are reused before adding Valkey. Compare successful latency, refusals, actual SQL and the effect on writes and readiness. Keep direct access for read-after-write and any decision that requires current values.

For a delay-tolerant display, define the public fields, validation, lifetime and access checks. Scope shared work and copies by environment, service, source and history, format, tenant, visibility, locale, object and any other input that changes the result. Keep personal fields and reader credentials out of shared work. Authorize before decoding protected input. If starting a lookup needs permission, enforce it in the service before calling the shared view. The view calls the required delivery check once per reader before revealing the result, including absence. Explicitly allow unconditional delivery only for permanently public data ([ADR 008](decisions/008-cache.md)).

Size for a cold cache across all replicas, including a rolling update. Keep the display limit below total HTTP concurrency and the pool-wide load limit below the display limit where capacity permits. The load limit covers projection queries only. Budget separately for each reader's access checks before admission and before disclosure, as well as writes, direct reads and readiness. A single connection can support one optional load with no reserve. A single HTTP slot offers no reserve either. These limits bound occupancy and cannot guarantee admission or eliminate database locks.

Assemble one shared source per pool at process startup and pass it to every display using that pool. Creating a source inside each view gives each its own allowance. A requested reserve always leaves room for at least one display load. Set a separate participant limit per view. Readers may leave independently. The process owns outstanding work and the shutdown wait.

Normalize equivalent inputs into one comparable key before reading. Use the platform's component encoding for the namespace and key together. Include the same identity in the stored value and validate it on read. A concurrent reader with a different typed key fails closed on a collision. A later cache hit relies on the product validator.

Attach the optional cache once. Start with the standard command timeouts. The lookup must finish within a shorter budget than the shared load. Size the difference for an actual source read during an outage. A fill uses only the remaining time. Budget separately for the reader's final access check and response.

Grant the display client only read and write access to its own key namespace with `GET` and `SET`. Let copies expire. A write leaves warm copies untouched, and an older read can still populate the cache after commit. Bypass both sharing and caching when a fresh revision is required. If a reader can lose access, check the current grant at delivery even when the source query also checks it.

Use immutable keys and projection values. A struct or array can contain other value types, but a nested pointer, slice or map would let one reader change another's result. Choose a positive cache lifetime in whole milliseconds. Each replica admits and coalesces its own loads.

### Choose what to limit

**Concurrent work.** The standard HTTP server caps requests in flight. Each admitted request, including a replay, holds a slot until its handler returns. A full or draining server returns 503 before authentication. Readiness also needs a slot. Liveness bypasses admission.

**Attempts.** If one caller measurably slows others down, the product can call a token bucket library directly. Give each budget one operation and one verified identity. Neither client-supplied identity headers nor idempotency keys establish identity.

| Budget | Key |
| --- | --- |
| Member within a team | Operation, tenant and account |
| Whole team | Operation and tenant |
| Before account lookup | Operation and the verified token's issuer and subject |
| Calling service | Operation and authenticated workload identity |

For example, after checking membership, try to take one token without waiting. Return 429 on exhaustion before reading the body or looking up a receipt. This saves command work but still incurs the cost of authorization. An admitted attempt spends its token even if input validation fails or the caller recovers a receipt.

To protect account lookup itself, check the budget earlier and document which refusal takes precedence. Check authentication (401) and required scopes (403) first. An early 429 can then precede a membership denial (403).

Each replica has an independent budget. New and restarted replicas can start with a full bucket. Limiting attempts cannot guarantee any caller a share of capacity. A strict shared ceiling requires a separate assessment of coordination across replicas. Services that omit attempt limits retain server admission and their business rules. The optional display cache plays no role in either decision.

### Call another service as a workload

Use the protected unary RPC profile for calls under the service's own authority. For example, a storefront can look up stock, checkout can also reserve stock and monitoring can check readiness. Keep tenant, object and business authorization in the owner. A workload certificate grants no user permissions.

**Owner.** Register the generated services on the supplied gRPC server. List the exact client DNS identities in the deployment and grant each its generated business methods in the product. Use one common grant only when every listed client has the same rights. Every admitted workload can check readiness, including a probe with no business methods. Startup rejects unlisted peers and grants for absent or streaming methods. Registration alone grants no access. Delegated owners grant readiness separately.

Choose the standalone process for a stateless owner. For PostgreSQL, supply the application write budget or choose [a dedicated reader projection](operations/reader.md). The reader checks its grants at startup. Supply a small query that exercises the required access at startup and on each readiness check. Use the same write budget in the command and at startup. Leave time for work after both the commit and response reserves.

**Caller.** Attach one connection per destination and trust profile during process assembly. Use the request client when the caller owes a response and the worker client for background jobs. Keep the generated client. The process owns the connection through shutdown. Mark dependencies required only when their outage makes the process unready. A local gateway can start during an outage. A protected process that checks dependencies on startup checks required access before serving. Keep optional peers out of those checks and decide [when a read may be omitted](architecture/delegated-commands.md#when-may-a-read-be-omitted) per operation.

**Identity.** A checkout process can dial an address such as `10.2.0.15:8443` while expecting the server DNS name `inventory.internal`. The owner allows the client certificate name `checkout.internal`. The short name used for telemetry carries no authority. Provision explicit CA files and certificates with exact lowercase DNS names and the appropriate client or server usage. A certificate matching two allowed identities is ambiguous. Roll the processes after replacing the files. A successful connection setup alone cannot prove remote readiness.

**Verification.** Use disposable certificates with the service test server. Call the same method with an allowed client and a denied client. Also exercise the readiness-only identity. For writes, verify the [evidence of refusal or uncertain commit](architecture/delegated-commands.md#who-decides-whether-a-command-ran) over the transport. Keep the original operation key through recovery.

### Delegate one unary RPC on behalf of a user

Expose the owner's HTTP operations directly when one process can own the public contract and the data. Use a [delegated portal](architecture/delegated-portals.md) when a separate service needs to act on the caller's behalf. Workload-only calls use the service RPC profile.

Bind each generated client to one owner address, TLS name and audience at startup. Configure a separate client for each owner. Require issuer discovery with a token endpoint for the portal. Verify that only the intended owner can present that TLS identity. The process owns readiness, draining and connection cleanup. Choose the [evidence required for a delegated command](architecture/delegated-commands.md) before mapping failures.

For writes, require the HTTP timeout to exceed the sum of the portal's response reserve and the owner's write reserve. The configured RPC timeout must also exceed the owner's reserve. Measure both stages under load. Token exchange and the RPC share the remaining HTTP budget, so a slow exchange can still leave too little time.

For a protected JSON command, use the same typed HTTP command adapter as a direct route. Give it the portal operation's policy. Pass the admitted scopes and normalized key to the delegated write, keeping the key only for the same logical operation. Return the call error unchanged so the policy can report the outcome. Define only the business rejections promised by this method. For a query, use a delegated read. Choose write semantics whenever a call can commit a change.

Supply a check for a successful reply with each call. For example, a lookup must return the requested object and a creation must confirm a usable identifier. Layer 2 exchanges the token, isolates outgoing metadata, makes one logical call and checks the reply before returning it. An invalid read result is a bad gateway response. An invalid write confirmation leaves the outcome unknown.

At the owner, list the permitted methods for each workload and the required user scopes for each business method. Reuse the operation's requirements across entry points. The delegated guard requires every scope before entering the handler. Resolve the verified user to a product principal and check current resource access before acting or disclosing a saved result or mismatch.

A read timeout returns 504. A write timeout returns 504 only with proof that the client stopped before dispatch or the owner confirmed no commit. Otherwise return 500 with `outcome_unknown`. A refusal settles only this attempt. For different semantics, compose the Layer 1 exchange, deadline reserve, peer client and server policy directly. The managed call records credential expiry and dispatch evidence when it returns. Use that evidence when translating failures to HTTP.

After a lost reply or unknown outcome, check the resource if known. Confirm the original key scope and retention window before replaying the same operation with the same user, key and parameters. If the first attempt never committed, this replay may create the resource. After an office transfer, for example, the same Booking key can create a second reservation. Stop automatic recovery and reconcile with the owner if access is denied, the scope or window is uncertain, or the owner returns an unusable success reply.

Before rollout, verify clock agreement, trailer propagation and intermediary retry policies. Correlate failures by trace, stage, operation kind, public code and source of evidence. Exclude tokens, raw metadata, keys and personal data. While wire contracts and stored decisions remain compatible, roll back the portal alone. Preserve records, receipts, pending work and original keys without mass replay.

### Choose the transaction boundary

| What the caller needs | Start with |
| --- | --- |
| Current data from a single query | Read directly through the pool with the request context |
| Atomic work with a caller-owned deadline | Use the transaction helper with session limits or the longer write limits |
| A request that commits on success and rolls back on error | Bind the write budget to the request timeout and pool during assembly, then use the operation's update callback |
| A saved response chosen before the business change | Use the standard receipt command and supply the winning change and replay authorization |
| A business record that already establishes the winner | Use the explicit write path when a successful replay should roll back tentative changes |

Pass the request context directly to the update or receipt command. Both reserve time for the response and commit. For the explicit write path, create the operation context once before lookup and pass the supplied work context to SQL. Use the same transaction for every change and required enqueue. Acquiring from the pool inside the callback can exhaust a single-connection pool or commit part of the change independently.

**When must permission hold?** A route check admits the caller. Check the verified caller's access to the tenant, object and action at the data owner.

* **At read time.** If the statement's snapshot is sufficient, include the permission predicate in the query that reads the object. An ordinary read can finish while revocation is in progress.
* **Through commit.** If revocation must wait for an authorized change, take a [shared lock on the membership row](operations/reader.md#membership-locks) in the winning write callback before changing business data. Use the supplied transaction. A check before entering it leaves a gap.
* **On replay.** Decide who may see the original result today. The standard receipt command calls the same replay check on a lookup hit and after losing a concurrent insert. Use its supplied connection or transaction to check the original object before revealing a result or an intent mismatch. An ordinary read suffices for snapshot visibility. Notes requires edit permission even to recover an edit, so it checks membership before looking up its own edit record.

Use the shared PostgreSQL HTTP or RPC error adapter before mapping remaining business errors. An unknown commit takes precedence over a timeout or cancellation even when both match the same error. A command without a recovery key needs independent evidence before another attempt.

### Recover a write by key

Choose one write budget when assembling the service. Use it for both startup validation and execution. The request must leave positive time after reserving the response and commit, including the portal's own response reserve when present. A signed notification that enters a transaction directly uses its own commit budget.

Choose the smallest record that proves the decision.

| Product constraint | Execution path |
|---|---|
| An existing business record proves the original decision, or the database generates the result during the change | Use the direct transaction path. Keep a single authoritative receipt and resolve concurrent attempts under the same key. |
| The result is a new identifier or a predictable revision | Pass the typed JSON command a cheap candidate value. Supply the winning change and the authorized replay check. Always return the runner's result, since a replay can replace the candidate. |
| Preparing the candidate needs a database clock or lock, or access must be checked before interpreting the original intent | Use the command runner with explicit transaction preparation and receipt decoding. Keep preparation free of business effects. |
| A fresh decision needs a remote read | Look up and authorize the saved decision first. Release the connection before the call, reserve time for persistence and still arbitrate concurrent writes locally. |

Scope each key to the tenant, caller and operation. Define the operation, saved response status, intent and response format versions together. Share the successful status with the HTTP writer. Choose equality explicitly. Use value equality only when each field already has one unambiguous representation. Preserve [readability across releases](architecture/conditional-editing.md#retention-and-release).

Check shared input rules before receipt lookup. The runner elects a single writer. Only the winner decides whether the reviewed revision still matches, whether new work is enabled and whether quota remains. Protect mutable permissions and object access through commit. Commit the receipt, quota change, business data and required work together or roll them all back. An ordinary refusal leaves a fresh key unused. If a refusal must bind the key, record that decision in the product.

Choose the obligation when assembling the executable. A local mail producer registers its delivery and queue access checks for startup and readiness. Supply the product's delivery identity, template and deadline. A new command must create a new delivery and job or roll back. For an independent subscriber, the producer records a publication job instead. The subscriber verifies duplicate events against its inbox before acknowledging them. Keep provider and broker calls outside the transaction and their credentials with the processes that use them.

Replay the same way whether lookup finds the receipt or a concurrent writer wins the insert. Validate the saved response and check current access to the original object before comparing intent. Skip feature and quota checks on replay. The product defines which request fields determine intent. Keep rollout settings out of that comparison. If a choice changes deferred work, save its version and inputs at acceptance. Workers honor that choice and check the deadline and current eligibility before each attempt.

Concurrent inserts can wait for a winner within the database budget. Only report `409 idempotency_in_progress` when the service has evidence that the matching operation is running. An ordinary lock timeout cannot establish that.

Keep receipt lookup open when refusing new obligations. Attempt limits or server overload can still delay it. After a lost reply or `500 outcome_unknown`, neither 429 nor 503 tells the caller whether an earlier write committed. Retry only the original request under the same scoped key within a confirmed recovery window and a bounded wait. If no command committed, current admission rules apply. If the window is unknown or expired, or a restore may have lost receipts, stop and [reconcile](decisions/004-contracts.md#client-recovery).

**Choose one source for a gradual rollout.** The product owns this decision. Services without a rollout need no extra configuration.

* Use strict startup YAML for infrequent changes when replicas may disagree during replacement, as in [Invitations](operations/release.md#invitation-resends). Default new features to off.
* If no new command may commit after confirmed closure, have every writer lock the same product record in PostgreSQL through commit. Close admission by updating that record.
* For managed segments or percentages, consider a provider SDK that evaluates locally by team. Define how long a snapshot remains usable. Replicas can disagree.

If a required rollout source is unavailable, refuse new work with `503 dependency_unavailable` and keep replay independent of that source.

### Save a reviewed revision

Give each accepted edit its own identifier. Use it in the notification's delivery key so a later save of the same exhibition creates another obligation. Keep the exhibition identifier for looking up the current recipient. If the letter must describe the original change, retain that version with the accepted edit instead of reading the latest title.

Start with the command runner and its standard receipt when the tenant and caller have stable UUIDs and the product can prepare the result before the change. Include the target, reviewed revision and proposed change in the intent. **Check the revision only in the winning write.** An earlier check could reject a retry that should recover a successful save. The receipt confirms that save. Read the resource again for its current state.

Notes uses a direct PostgreSQL transaction and its existing edit history as the sole receipt. Each accepted edit advances the revision once. For a stale edit, keep the draft, review the latest state and submit a new decision with a fresh key. See [Conditional editing and recovery](architecture/conditional-editing.md) for permissions, retention and upgrades.

Protect the invariant shared by competing writers. Booking enforces room exclusivity across reservations because each reservation has its own identity. Services without conditional edits need no additional infrastructure.

### Distinguish replay, repair and a new request

| Caller intent | Product decision | Durable effect |
| --- | --- | --- |
| Recover an invitation or resend after a lost reply | Check access to the saved invitation and compare the original recipient for creation or invitation ID for resend | Return the original result without consuming another resend slot or queuing mail |
| Ask for another invitation email | Use a new key for the bodyless resend operation in the local mail profile | Commit the receipt, resend slot, delivery and job together |
| Repair a failed send | Reconcile provider evidence and check the remaining delivery window | Keep the original delivery identity and provider key |
| Repeat a reservation through a different transport | Resolve the same customer and office, recheck room access and compare the room under the original key | The reservation itself records the decision. Only the winning insert queues a confirmation |

Invitations uses one configured team ID. Check membership before binding parameters. In the resend transaction, verify that the original creator still has read and invite permissions and access to the invitation.

When new resends are disabled, a new request gets 403 before the quota check. When enabled, the first resend can follow creation immediately. Each invitation allows one new resend per minute. An occupied slot gives 429. Both refusals leave the new key unused. An authorized replay with the original key returns the saved 202 in either configuration. The minute governs acceptance independently of receipt retention and actual mail delivery.

Use the bodyless command adapter for a keyed request without a payload. Keep generated routing and the same authorization policy, validate the resource identifier and map the operation result once. Publish the extension only to clients of an executable that mounts it.

When identical submissions are separate actions, preserve that distinction. Commit explicitly and report uncertainty if the reply to commit is lost. Without a replay key the caller must reconcile before submitting again. Matching content alone cannot identify the original operation.

### Verify a write and its recovery

Start with an isolated, migrated database. Mount the product's routes with the application pool and run the product's startup checks. Keep a separate control connection to the same database. Leave workers and cleanup off. From the product root, find the signed request, write barrier and lost reply helpers in the platform copy.

```sh
go doc -all ./internal/platform/identity/bearer/bearertest
go doc -all ./internal/platform/postgres/postgrestest
go doc -all ./internal/platform/web/webtest
```

1. **Issue a local token.** Use one test issuer and the same client and audience for its protected handler and access token. Supply the product's route groups, subject and scopes. Grant the subject access under that issuer in the database. Describe the write once with its method, target, unquoted UUID key and optional JSON. Build a fresh request for each attempt. Check that missing credentials and insufficient scopes leave no effect.
2. **Lose the first HTTP reply.** Pass the protected handler and a fresh request to the loopback helper. It waits for one normal handler return, captures the response and requires a client disconnect. A relative target uses HTTP. An HTTPS target exercises a real loopback TLS handshake. Direct handler calls alone cannot establish TLS.
3. **Check the decision before retrying.** Compare the captured status and resource identity with a consistent snapshot from the control connection. Count all rows before checking links. For an invitation with local mail expect one invitation, its receipt, one pending delivery and one available job targeting that delivery. Within the replay window, send the same authorized write again. Compare the response and the entire snapshot, including job identities.
4. **Prove contention on a fresh key.** Give the concurrent HTTP helper a bounded context, the application pool, control connection, target table, handler and two fresh requests. It prepares one session per writer and uses the PostgreSQL write barrier to observe both sessions blocked on that table before release. Check both replies in request order and the committed effect. Use the underlying barrier for non-HTTP writers. When the guarantee concerns a particular row, lock that row and observe its blocking chain separately.
5. **Revoke access.** Retry the original request with the still-valid token. Check the product's refusal, absence of saved data in the response and unchanged business effects.

A lost HTTP reply leaves the database acknowledgement intact. To test an uncertain commit, route a dedicated database connection through the proxy and pause replies at commit. The proxy only observes withheld bytes. Confirm the commit through a separate connection before disconnecting. A missing row while the transaction is running cannot prove rollback. Resuming traffic keeps the proxy available. Shutting it down closes all proxied sessions and waits for them to finish. If access lapses or the replay window is uncertain, stop and reconcile.

Start a worker to check execution and a real broker to check redelivery. Loopback and a simulated provider exercise local recovery. Verify production ingress and provider guarantees separately.

### Make background work recoverable

Start with the obligation. Use a delayed job for one deadline and a periodic scan for repeatable maintenance. If every period matters, record the periods owed and completed so a later scan can recover missed work. Use the existing mail, export, webhook or publication workflow when its guarantees fit.

1. **Describe the job once.** Give the arguments a stable kind and a fixed queue in their River insertion defaults. Both must be available on the zero value. Use that description for registration, scheduling and selective cleanup. For a queue chosen by the product profile, pass the same explicit queue at each boundary.
2. **Commit the obligation.** Select the queue migration and producer grant. Attach the transactional producer to the process and its writing pool to register queue permissions for startup and readiness, supplying any additional product grants. Where a process must still serve replays without enqueue permissions, check those permissions on the new-write path instead. Insert through the business transaction, supplying just the request-specific fields such as the due time, and return insertion errors to the transaction owner. For a renewable reservation, include its revision and schedule the next check with each extension.
3. **Choose the effect.** For a short local write, register a transaction function and a confirmation read. Recheck the revision and deadline while applying the change. Decide what proves that this revision is resolved after a lost commit reply. For an external effect, use a River worker and reconcile the provider's evidence before repeating an uncertain operation. Define what to do when attempts run out.
4. **Assemble the process.** Start with the standard PostgreSQL jobs command. Use a custom configuration to prepare additional clients. Register the handlers, their queue concurrency and the access checks for product tables. Mail and export workers can share one registry in either order. Their default shutdown budget allows a full attempt. If you override it, set it once for the process and leave time after cancellation for the longest confirmation or delivery update. Attach local diagnostics only where needed. A failed readiness probe reports a problem while the worker may still accept work.
5. **Check every potential leader.** Share one [maintenance plan](architecture/messaging.md#starting-a-worker) across every worker and relay before enabling writers, including all retained job kinds, queues and periodic schedules. Keep older arguments decodable during rollout and recovery. Exercise leader turnover and verify both a successful local change and a rollback. Choose [what can expire](#choose-what-can-expire) separately.

For a cross-service fact, follow the [publication and subscription guide](#publish-and-consume-a-business-fact). Keep local work in the service's own queue when no independent subscriber needs the fact.

For an event that requires a follow-up, persist the evidence linking the decision to that follow-up. Check it when recovering a duplicate receipt. Use a conditional write for a complete snapshot. If every intermediate revision matters, the product must own gap recovery. A producer that promises an authoritative fact must verify its binding to the recorded publication before sending or redriving the original bytes.

Use the business resource as the status page when it identifies a single request. Tickets creates a [separate export](architecture/exports.md) because each run can capture a different snapshot. The receipt always identifies the original run. The export records the decision, and the queue tracks attempts. A successful export stays successful when its file expires.

Attach the export command to the protected API and supply a business filter, its equality rule and current authorization. The command commits the receipt, export and job together. Apply admission limits only to new work. Use the export reader for owner-scoped status and download. Register the export worker with a snapshot writer and a permission check that holds the grant through publication. A reader who cannot download gets no file link.

Give each attempt a limited right to publish. A newer claim supersedes the older one. Reconcile a missing or terminal job only after checking the product decision and any live claim. This works for a reproducible file. An external charge requires evidence from the provider before another attempt is safe.

### Publish and consume a business fact

Give each versioned subject one typed Protobuf contract. Supply a pure domain check that agrees with the entity, revision and causal link in the envelope. Share it across writing, relay verification and reading. Keep the stream destination with the producer and relay so independent readers can use the contract without importing a queue.

1. **Record the occurrence.** Attach the route when assembling the producer. In the winning command transaction, record the business change and enqueue the typed payload with its entity and occurrence time. The standard writer allocates a fresh event ID. When a decision already owns an event ID, encode with that ID and enqueue the original message in the same transaction. Propagate every failure so the transaction rolls back. Recover a lost reply through the command receipt.
2. **Choose the evidence.** For an informational notice, use the route and contract check. For a fact that authorizes a downstream decision, store the returned publication reference with the decision. Supply a lookup of the recorded event ID, job ID and digest for the relay to compare. Include the selected destination in the decision if it varies. Use a custom verifier when the actual values must also match a stored outcome.
3. **Run the relay separately.** Supply the verifier, worker count and any product access checks. The relay registers its publication queue. For a shared database, add the same retained job declarations and schedules used by the other leaders. Keep broker credentials out of the API.
4. **Apply the fact.** Give each independent reaction its own durable subscription and stable logical identity. Pair the contract decoder with a transactional effect. The inbox records the receipt, runs the effect once for matching deliveries and acknowledges after commit. Include mandatory follow-up work in that transaction.

Before releasing writers, [check the deployed delivery settings](architecture/messaging.md#verify-delivery-before-enabling-writers). Exercise a rollback, replay the accepted command and redeliver the same original. Expect no publication after rollback, one stored obligation after replay and one local effect per logical consumer. A producer commit proves acceptance of the obligation. A broker acknowledgement proves stream acceptance. Check the subscriber's business record for completion.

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

Give each authorized send a stable delivery key, source kind, source UUID, versioned template and deadline. Replaying a command returns the saved result. Redelivery of the same event checks the inbox receipt. A different event may reuse a key only for the same source and template, preserving the original deadline. A finalized delivery can outlive its job. A pending delivery needs a runnable job. Missing, parked or terminal work prevents reuse and keeps [recovery](architecture/messaging.md#quarantine-lost-final-delivery-and-transactional-redrive) open. Never create a replacement job to resolve an uncertain send.

Preparation runs again on retries with the saved source and template references. Decide which inputs must remain frozen, recheck current eligibility and render the saved version for the authorized address. Return a cancellation with a short, non-sensitive reason when permission ends, or retry a temporary lookup failure. Register subject, plain text and HTML together and test rendering with representative product data. Deploy workers that can read both versions before producing new work, and keep older templates through retries, rollback and recovery; an unknown version fails the delivery.

The worker releases the transaction before contacting the provider or relay. It sets the send context to the earliest of the delivery deadline, any shorter source deadline and the transport timeout. SMTP setup can outlast the context; the client checks expiry after setup before submitting the message. A timeout cannot retract accepted mail. Ordinary local and remote Resend workers also bound submission from queue creation, so a sufficiently old job can expire before its first send. Tracking measures the provider window from the first authorized attempt and checks the original parameters locally. Queue acceptance proves only that the obligation was recorded, and SMTP acceptance can still produce two copies with the same message identifier after a lost reply. Choose the transport accordingly and decide who investigates [exhausted or uncertain sends](operations/README.md#mail-acceptance-and-duplicate-risk).

### Consume an event

Start with the decision that must survive a crash. A mileage service adds every distinct trip segment, even when the second arrives first. A dashboard receiving complete trip totals can ignore older revisions. A workflow requiring every transition needs a source of missing history and a way to resume after a gap. Choose the [ordering rule](architecture/messaging.md#ordering-and-mixed-release-evolution) before writing the handler.

1. **Prepare the worker database.** Copy the inbox schema into the service's [ordered migration history](decisions/011-postgres.md). Select the worker role and inbox verification in the migrator. Grant and check the product writes separately. Add River only for queued follow-up work.
2. **Bind one logical effect.** Give the handler a stable consumer name. Use a fixed handler for one subscription. When a binary serves several independent subscriptions, build the selected handler with the configured identity. Give each independent effect its own durable pull consumer. Replicas of one effect share its durable and receipt history.
3. **Decode and decide.** Decode the expected subject through the shared envelope and preserve its identity. Validate the business payload. Use the supplied transaction for the decision and every mandatory job or publication. Leave receipt election, retries and acknowledgement to the subscriber.
4. **Plan recovery.** If the receipt alone cannot establish the result, register a check of the stored decision or required work alongside the effect. Use the same handler for [transactional redrive](architecture/messaging.md#quarantine-lost-final-delivery-and-transactional-redrive). A check must also work when a concurrent delivery has already committed.

| What the handler knows | What to return |
| --- | --- |
| Decision complete, including a deliberate refusal or an older snapshot | Success after saving any required consequences |
| Payment arrived after a reservation expired | If compensation is required, save that obligation in the transaction before returning success |
| Malformed data, unsupported contract or contradictory fact | The corresponding permanent error so the original enters quarantine |
| Temporary dependency failure or missing predecessor | An error so the transaction rolls back. Arrange recovery if a retry alone cannot close the gap |

Verify the result through the product's own records. Deliver two distinct facts in reverse order, then deliver an identical original twice. A conflicting original under the same event identity must leave the winning decision intact. Interrupt a required follow-up write and confirm that the receipt rolls back with it. For recovery, try a different consumer of the same subject before the intended one. Only the intended handler may close the case.

### Receive signed notifications

For a [Stripe test payment](operations/stripe-test.md), start with the dedicated payment receiver and notice worker. They supply the verifier, projection, replay comparison, intent lookup and status inquiry. The following assembly steps apply when defining a new subscription.

Choose the account, environment and subscription in trusted configuration. Keep them stable through endpoint key rotation. Expose only the exact signed operation on the external listener. Give its process the verification keys and receipt permissions. Keep permission to initiate payments or send mail with the outgoing executor.

Use the shared intake if the provider supplies the event time and accepts HTTP 200 for a recorded conflict. The product must also be able to pause pending work for review. The signature timestamp establishes delivery freshness. Use it as the event time only if the provider guarantees they coincide.

Supply the verifier, a minimal versioned projection and its comparison rule. Install the receipt schema and role grants as service migrations. Register the webhook job type with every maintenance leader before admitting traffic. The intake verifies the bounded body and commits a new receipt and one River job together. HTTP 200 acknowledges delivery. Only the worker applies the business effect.

* **Replay.** Supported events with the same source, ID and type match on identical body bytes. For different bytes, the intake compares projections of the same version using your rule. A match leaves the original receipt and job alone.
* **Conflict.** If the same source and ID carry a different supported type or a conflicting projection, the intake records the new variant for [operator review](operations/webhook-redrive.md) and returns 200. It blocks a pending receipt and leaves a completed decision intact. Keep the original projection readable through recovery.
* **Subscription.** Verified events outside the subscription get 200 without a database lookup, even for a known ID. If the verifier identifies a subscribed event but cannot supply a compatible projection or event time, the intake returns a retryable failure.

In the worker, obtain external proof before starting the transaction. The shared attempt runner locks the receipt and verifies the current job attempt. The product rechecks the local binding, applies its decision and chooses whether to complete, block or retry. Completion and blocking commit the product changes, any required publication, the receipt decision and job completion together.

When evidence is still pending, the product can save progress or a hold and request a retry after commit. The runner leaves the receipt pending and reports the retry only after a successful commit. A transaction error takes precedence. The product decides what to do on the last attempt.

If the contract lacks an event time or requires a different response or treatment of pending work, use the bounded body reader and verifier directly. The product owns conflict evidence and review on this path. For a short local effect with no network calls, commit it directly with the receipt.

For example, a courier service can commit a receipt and one job together for a known shipment, then return 202. On retry, compare the signed body digest with the stored digest. Return 202 for identical bytes or 409 for changed bytes under the same ID, leaving the first delivery eligible to run.

On either path, keep jobs free of provider payloads. Give the business fact its own unique key. Two event IDs can report the same delivery, so commit the delivered status and a single bonus keyed by shipment together.

### Accept and settle a payment

The standard payment assembly covers one payment per reservation in a dedicated payments database where the provider can identify an operation by a stable payment reference. Products that need another charge on the same reservation after a confirmed decline, recurring subscriptions, partial payments or refunds need a different obligation model.

Choose one settlement topology per database before release:

* **Local settlement** commits the terminal payment fact and any same-database product consequence together.
* **Event settlement** commits the fact, its publication binding and the publication job together. Supply the event publication contract to the payment relay for that profile so the relay verifies each publication against the recorded fact and maintains the reconciliation schedule whenever it becomes the River leader.

Accept payments through the payment producer so startup checks verify the table shape, receipt key and reservation uniqueness before traffic arrives. For Stripe, bind the producer to the approved account at startup and include its access check in readiness. Keep payment tokens and dispatch deadlines out of stored receipts. Enforce caller authorization before input validation and before comparing a replayed intent. Authorize the payable reservation, recheck ownership and price and compute the dispatch deadline inside the winning transaction; on replay, recheck current access while preserving the original token and deadline. Uniqueness of a reservation alone cannot recover a lost response.

Define one settlement plan in the product and reuse it across the executor, reconciliation and signed notification processes. Attach any same-database business consequence to the recording of a new terminal fact on that shared plan so direct replies, polling, periodic or targeted reconciliation and signed notifications apply it once alongside the payment fact. An error rolls back both changes and any publication. Keep network calls out of that transaction and record external follow-ups in PostgreSQL instead.

Use the generic executor for providers that look up status by payment reference. Once dispatch is authorized, retries only request status, and status inquiries carry the expected payment identity, amount and currency so the adapter can verify terms without querying the database. A lost response or empty lookup leaves the reservation held. Use a provider-specific executor when authorization needs multiple stages, and use the [Stripe profile](operations/stripe-test.md) only in test mode.

Keep four caller and operator actions distinct:

| Need | Action |
| --- | --- |
| Lost the acceptance reply | Repeat the original idempotent command with the same key and intent |
| Check whether the payment settled | Read the owner payment state without exposing internal provider evidence |
| Provider recovered after an outage or uncertain result | Request targeted reconciliation for that specific payment identifier; never start a second charge |
| Downstream consumer missed confirmation | Recover the original immutable publication with its event identity |

### Call a provider

For mail, decide whether acceptance by the provider is sufficient. [Tracking delivery to an individual recipient](operations/resend-delivery.md) ties the authorized attempt to a provider message using the send response or a matching signed event. Only the delivery event proves arrival at the recipient’s mail server. Keep permission to accept notifications separate from the ability to send. Reconcile outstanding evidence before retrying or declaring delivery.

For a new provider, attach one managed HTTPS endpoint per origin and trust profile during process assembly. In a database service, use the preparation step before opening the pool. Supply a trusted base address without query or fragment delimiters, an explicit trust source (`system` or a PEM file), a positive timeout in milliseconds and a response size limit in bytes. Use a developer-defined component name for configuration diagnostics. Assembly validates the address, loads trust and registers idle connection cleanup with the process. Keep credentials and route construction in the adapter. User-selected destinations need a separate access policy.

The operation owner reserves time for local completion once, before dispatch. Pass the resulting context through response validation. Skip dispatch if the budget is spent. A worker can use its own deadline without reserving time for an HTTP reply.

* **Direct HTTP.** For a rate lookup, build a standard request with the path and query. Use the endpoint's complete response read to get the status and bounded body together. It closes the body and discards incomplete replies. Check the status and decode the entire message before accepting a rate. A valid first object can hide a damaged ending.
* **Provider SDK.** Supply the same base address and client to the SDK. Verify that it uses them for every request, honors cancellation, closes bodies and leaves retries to the operation owner. Check what it actually returns on a partial reply. Resend uses a successful SDK result with a valid message ID as evidence of acceptance. This establishes neither a complete response body nor delivery to the recipient.

Use the standard client directly when headers or a status from a partial response matter. Close every response body. For custom header limits, supply a transport with the required TLS and proxy settings to the restricted client. When transferring cleanup to the process, use the ownership operation that releases the resource even if registration fails. A standalone process can own the client directly and close idle connections after its work finishes.

Translate failures to safe categories at the adapter. Keep raw errors, URLs, credentials, message contents and provider responses out of diagnostics. A lost reply leaves the effect unknown. Before repeating a write, check the provider's rules for the key, request contents and retry window. A single application call can produce multiple network sends ([ADR 012](decisions/012-runtime.md)).

### Optional TypeScript client

With Node and npm available, run `just generate-typescript <openapi.yaml> <client.d.ts>` for your service and use the generated paths with `openapi-fetch`. Regenerate when the service contract changes. The generator and compiler install in a temporary directory. Go builds and ordinary Go checks remain independent of Node. Run `just check-typescript` with local Docker to verify the examples against their HTTP services.

Before sending, save the caller, tenant, intent, key, first attempt time and original replay deadline together. Use the shared status and problem code classification to decide which action to consider. Check identity and the remaining recovery window again before every resend, including after a wait or restart. A longer window in a newer client cannot extend an existing deadline. Stop automatic recovery if an older snapshot lacks the timing evidence needed to verify that window. Once the resource link is known, resume by reading it. Preserve a decision to stop automatic retries across sign-ins.

The product owns secure storage, authentication and the waiting budget. Supply the verified identity and access token from the same login and bind the API origin to the tenant. Keep credentials and payment tokens out of logs and persisted client state. Treat generated types as compile-time checks. Reject monetary values outside JavaScript’s safe integer range or use an exact representation end to end.

## 4. Morning handoff checklist

Before declaring a backend ready for frontend integration and deployment ([ADR 007](decisions/007-release.md)), deliver:

* Valid, up-to-date OpenAPI (and Protobuf) contracts verified against regenerated bindings.
* Service-local SQL migrations, least-privilege role grants, and runnable configuration templates.
* Working liveness and readiness probes, redacted structured logs, and standard OpenTelemetry metrics matching the portable alert rules.
* Falsifiable unit and integration tests exercising real transport, storage, and failure paths (including unknown commit outcomes and graceful shutdown).
* Parameterized non-root container build inputs and operator recovery guidance for irreversible side effects.

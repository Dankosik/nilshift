# Messaging, Webhooks, and Payments

[Building a service](../building-a-service.md) · [Quickstart](../quickstart.md) · [Messaging architecture](../architecture/messaging.md) · [Delivery profile ADR](../decisions/005-delivery-profile.md) · [Webhook redrive](../operations/webhook-redrive.md)

Use this guide to publish durable domain facts through a transactional outbox, consume JetStream events with an atomic inbox, ingest signed third-party webhooks, orchestrate payment settlement, and call external HTTPS providers fail-closed.

## Publish domain facts with a transactional outbox

Share one typed Protobuf contract (`internal/platform/messaging/event`) per versioned subject. Producer, relay, and subscriber reuse one pure domain validation function checking envelope entity, revision, and causal link. Keep broker streams and subjects with the producer and relay so consumers never import queue packages.

Copy `dev/generate` without repository tests, install Buf and Go Protobuf plugins (`mise install` and `just tools`), keep `buf.gen.yaml` beside `api/`, and reserve `gen/` or `internal/gen/` for generated Go bindings. Running `just generate` / `go run ./dev/generate check` (with `.tools/bin` on `PATH`) discovers every product `buf.gen.yaml` across the repository (excluding dotfiles, `vendor`, `node_modules`, `testdata`, and top-level `dev/`); pass a directory to target one contract:

```sh
just generate proto loyalty/events/api
just check-proto loyalty/events/api
```

Assemble durable publication in four steps using `internal/platform/messaging/outbox` (`outbox`, `outboxjob`, `relay`):

1. **Attach the route at assembly.** Call `outboxjob.Attach(life, pool, route)` to validate the route and register River producer access checks on `*proc.Scope`. Atomically enqueue the typed payload, entity reference, and occurrence timestamp inside the winning write transaction. Let the writer allocate a fresh event ID—or, if the decision already persists an event ID, encode with that ID and enqueue the original bytes. Wrap enqueue errors in `command.Required(...)` so failure rolls back the transaction, and recover lost replies by receipt.
2. **Choose notice vs authoritative verification.** For lightweight notices, verify route and contract with `relay.ContractOnly(route)`. For authoritative facts, persist `outbox.PublicationRef` (and any variable destination) alongside the business decision and use `relay.Bound(route, ...)` so the relay verifies event ID, job ID, and payload digest before publishing or redriving original bytes. Add custom outcome checks when needed.
3. **Run a dedicated relay.** Deploy `internal/platform/messaging/outbox/relay` with the verifier, worker count, and product checks. It registers the publication queue and connects to JetStream (`internal/platform/messaging/jetstream`). Match the River maintenance declarations and periodic schedules of all other leaders on that database. Keep JetStream publish credentials off API binaries.
4. **Verify before enabling writers.** [Check deployed delivery settings](../architecture/messaging.md#verify-delivery-before-enabling-writers) before opening traffic. Confirm zero publications on rollback, one obligation after replay, and one durable effect per consumer after broker redelivery. Database commit proves the obligation, JetStream `ACK` proves stream acceptance, and inbox receipts prove consumer completion.

```go
var orderConfirmed = event.Proto(event.Subject("orders.confirmed.v1"), validateOrderConfirmed)

publish, err := outboxjob.Attach(life, pool, outbox.Route[*ordersv1.Confirmed]{
	Stream:   "ORDERS",
	Contract: orderConfirmed,
})
```

## Consume events transactionally

Choose your [ordering and mixed-release contract](../architecture/messaging.md#ordering-and-mixed-release-evolution) before publishing:

* **Latest state.** Atomically accept newer full snapshots and define an explicit conflict policy for equal revisions.
* **Independent increments.** Apply each distinct fact once with its inbox receipt (for example, crediting distinct shipment segments in any order) and reconcile periodically for completeness.
* **Ordered transitions.** Check predecessors inside the transaction, arrange gap repair when retries cannot close a missing link, and resume cleanly after restart.

Assemble one subscriber (`internal/platform/messaging/inbox` and `internal/platform/messaging/inbox/runner`) per independent reaction, preserving subscriber identity across scaling and broker generations:

1. **Migrate the inbox.** Add `app.inbox` and `app.inbox_quarantine` to the service's [ordered migration history](../decisions/011-postgres.md) (`bash dev/migrations.sh add <dir> inbox`), verify with `migrate.Inbox()`, and grant product table rights separately to the worker role. Add River migrations only if the consumer enqueues follow-up jobs (or use `internal/platform/messaging/inbox/inboxmail` for subscriber-driven email).
2. **Assign a stable consumer identity.** Give each logical effect one stable name and durable pull consumer; replicas share durable state and receipt history. Embed `runner.Config` in product configs for custom YAML fields (`runner.Subscriber[Config]{ConfigFile: ...}.Main()`), pass `postgres.TableAccess.CheckAccess` directly to `CheckAccess` (the runner classifies required access errors automatically), supply `Apply(ctx, pool, cfg, life)` to attach `*proc.Scope` dependencies on the open pool, or use `runner.Fixed[runner.Config](handler)` for stateless handlers.
3. **Commit decision before ACK.** Decode the expected subject through `event.Contract`, preserve event identity, and validate payload fields. Commit the product state change and any mandatory jobs or outbox records inside the `pgx.Tx` passed to `inbox.Handle` (or `inbox.HandleVerified`). The subscriber elects the receipt winner, retries temporary failures, and sends JetStream `DoubleAck` only after commit succeeds.
4. **Support transactional redrive.** Live duplicates short-circuit on `app.inbox`. For [transactional redrive from quarantine](../architecture/messaging.md#quarantine-lost-final-delivery-and-transactional-redrive), reuse the handler and register verification checks (`inbox.HandleVerified`) for decisions or follow-up work that the inbox receipt alone cannot prove, handling concurrent commits cleanly.

| Observation | Handler return |
| --- | --- |
| Completed decision, deliberate refusal, or older snapshot | Return `nil` after committing any required consequences |
| Late fact after expiry (such as a late payment) | Return `nil` after recording the required compensation obligation |
| Malformed, unsupported, or contradictory fact | Return a permanent error to commit the message to quarantine before `Term` |
| Transient outage or missing predecessor | Return a retryable error to roll back and leave the message unacknowledged; arrange gap repair if retries cannot close it |

Before release, test on a fresh database with reversed facts, duplicates, and same-ID conflicts—preserving the first winner—and interrupt mandatory follow-up work to verify the inbox receipt rolls back. Test another consumer on the same subject first so only the intended consumer closes the case.

## Receive signed notifications

Fix the provider account, environment, and event subscription in trusted configuration across signing-key rotations. Expose only the signed webhook route, and separate signature verification and receipt privileges (`pgapi.Webhook` / `postgres.NewWebhookPool`) from payment-execution or mail-sending credentials.

* For test-mode Stripe notifications, use the dedicated receiver (`internal/platform/payments/stripe/receiver`), verifier (`internal/platform/webhook/stripe`), and notice worker (`internal/platform/payments/stripe/stripenotice`); see the [Stripe test runbook](../operations/stripe-test.md).
* For tracked local Resend delivery webhooks, use `internal/platform/webhook/resendhook` and `internal/platform/webhook/resendpost` (built on `internal/platform/webhook/svix`), mounted via `bearerapi.API.SignedPOSTs`; see the [Resend delivery runbook](../operations/resend-delivery.md).

### Shared transactional intake (`internal/platform/webhook/ingest`)

Use **shared intake** (`ingest.New`) when the provider supplies event time, accepts HTTP `200` for recorded conflicting variants, and your product can pause pending work for operator review. Signature timestamps establish delivery freshness—use them as event time only when the provider guarantees they coincide.

Pass only the commit reserve to shared intake: it caps the database operation even without a host deadline, reserves response time under tighter request deadlines, and rejects settings that leave no work time. A lost commit confirmation leaves acceptance uncertain.

Supply a signature verifier, minimal versioned projection, and comparison rule; migrate webhook receipts and grants (`bash dev/migrations.sh add <dir> webhooks`); and register `ingest.Kind` jobs on every River maintenance leader before opening traffic. Always [verify the signature and envelope](../decisions/004-contracts.md#event-evolution) on the bounded body before checking the subscription.

| Verified webhook event | Shared intake behavior |
| --- | --- |
| Outside the configured subscription (even with a known ID) | Return `200` without touching PostgreSQL |
| Subscribed, but event time or compatible projection unavailable after verification | Return a retryable `5xx` failure |
| New supported event | Commit receipt and one River job atomically, then return `200` |
| Same source, ID, and type with identical bytes or equivalent same-version projection | Return `200` without modifying receipt or job |
| Same source and ID, different supported type or conflicting projection | Record the variant in `app.webhook_conflicts` for [operator review](../operations/webhook-redrive.md), block pending work while preserving completed decisions, and return `200` |

Keep original projections readable through recovery. Operators can authorize another attempt or close a reviewed case via `ingest.Redrive`. Only workers apply queued effects:

1. Fetch any required external provider evidence **before** locking the webhook receipt and verifying the active River attempt (`ingest.LoadForAttempt`).
2. Recheck local resource bindings inside the transaction.
3. Commit completion (`ingest.Completed`) or blocking (`ingest.Blocked`) atomically with product changes, mandatory publications, receipt status, and River job completion.
4. For still-pending external evidence, commit progress or a hold (`ingest.RetryAfterCommit`) before retrying while keeping the receipt pending. Transaction errors take precedence; define an explicit final-attempt policy.

### Custom signed intake

When a provider lacks event time or requires different HTTP statuses, conflict responses, or pending-work rules, use the bounded HTTP reader and signature verifier (`internal/platform/webhook/svix` or custom verifier) directly. Own conflict evidence and review yourself; short local effects with no network calls may commit directly with the receipt. For example, a shipment-tracking receiver can commit a known shipment's receipt and job together and return `202`, comparing signed body digests on replay (`202` for identical bytes, `409` for altered bytes under the same ID while keeping the original job eligible).

On both shared and custom paths, keep raw provider payloads out of River jobs and key business facts independently—two distinct webhook event IDs can report the same delivery, so commit the delivered status and one shipment-keyed bonus atomically.

## Accept and settle payments

The payment packages (`internal/platform/payments/{payenqueue,paymentstate,paymentschema,payworker,paymentrelay}` and `internal/platform/payments/stripe/...`) model a dedicated payment database, one payment per reservation, and stable provider references. Repeat charges after decline, subscriptions, partial payments, and refunds require a separate obligation model.

Choose one settlement mode per database before release and match migrator (`paymentschema.LocalMigrations` / `EventsMigrations`, or Stripe test-mode equivalents) and worker to that mode (`payworker.LocalSettlement()` or `payworker.EventsSettlement(pub)`):

* **`local` mode** commits immutable settlement facts and local consequences in the payment database.
* **`events` mode** atomically commits settlement facts together with outbox publication bindings and River jobs, requiring a relay (`paymentrelay` or `payments/stripe/striperelay`) that verifies facts and participates in River leadership.
* Workers and relays verify the database's settlement mode before River starts. Only release owners choose or change mode for an [existing database](../operations/README.md#payments-settlement-mode), and every potential River leader must declare retained kinds and schedule reconciliation even during rollback ([ADR 005](../decisions/005-delivery-profile.md)).

Follow four strict boundaries across payment lifecycles:

* **Accept.** The producer (`payenqueue.NewProducer` or `payenqueue.NewStripeProducer`) verifies table shape, receipt key, and reservation uniqueness before traffic (binding test-mode Stripe to one approved account at startup and checking access on `/readyz`). Authorize before validating input or comparing intent. In the winning transaction, authorize the reservation, recheck ownership and immutable price, and compute the dispatch deadline. Keep payment tokens and dispatch deadlines out of receipts while preserving both on authorized replay; reservation uniqueness alone cannot recover lost replies.
* **Execute.** The generic executor submits at most one charge on the first authorized attempt; after dispatch authorization, retries only inquire by original payment reference. Supply identity, amount, and currency for verification without extra database queries inside network calls, and hold reservations on missing replies or empty lookups. Use specialized executors for multistage flows, and use the [test-mode Stripe profile](../operations/stripe-test.md) (`payments/stripe/stripeclient` enforces `rk_test_` keys and `LiveMode == false` on a dedicated test database) strictly in test mode.
* **Interpret replies.** Distinguish an accepted request, an attempted charge, and a confirmed terminal outcome. A provider decline requires a charge identity and reason; insufficient evidence leaves the outcome unconfirmed. Report a missing provider record separately from an incomplete record—neither authorizes another charge.
* **Settle.** Share one `payworker.SettlementPlan` across direct replies, polling, periodic/targeted reconciliation, and signed webhooks. Apply downstream consequences once per new terminal fact, roll back changes and publication together on error, persist external obligations in PostgreSQL, and keep all network calls outside transactions.

| Situation | Action |
| --- | --- |
| Lost HTTP acceptance reply | Repeat identical `Idempotency-Key` and intent within retention |
| Read current settlement status | Read owner state (`paymentstate.Current`) without exposing raw provider evidence |
| Uncertain charge or missing reply | Reconcile by original payment ID; never submit a second charge |
| Missed downstream confirmation | Redrive the immutable outbox publication with the original event ID |

## Call external HTTPS providers

Before calling a provider, decide what proof you need—for example, Resend API acceptance proves submission to Resend, whereas [tracked delivery](../operations/resend-delivery.md) links authorized attempts to signed delivery webhooks to prove arrival at the recipient's mail server. Keep webhook intake credentials separate from outbound sending credentials and reconcile evidence before retrying or declaring delivery.

Attach one managed HTTPS endpoint per origin and trust profile via `providerhttp.Attach` (`internal/platform/web/providerhttp`) **before** opening any database pool. Supply a trusted base URL without query or fragment delimiters, explicit TLS trust (`system` or a PEM CA file), positive millisecond timeout, maximum response byte limit, and fixed diagnostic component name. Attachment validates addresses, loads trust roots, pins requests to that origin (blocking SSRF and redirects via `internal/platform/web/httpclient`), and registers idle-connection cleanup on `*proc.Scope`. Adapters own provider credentials and paths; user-selected destinations require an explicit separate access policy.

Reserve local completion time once before dispatch and skip dispatch if the budget is already exhausted, carrying that derived context through response validation. Background workers can omit HTTP reply reserves under their own job deadline.

* **Direct HTTP.** Build a standard request with path and query against the pinned endpoint. Use complete bounded reads that return status and body together, close the response body, and discard truncated replies. Verify status codes and decode the complete body (trailing garbage after a valid first JSON object must fail).
* **Official provider SDKs.** Pass the same pinned base URL and restricted `*http.Client` (`httpclient.New` or `httpclient.Restrict`) into the SDK. Verify every SDK call honors that client, respects `context.Context` cancellation, closes bodies, and disables SDK retries so retry policy has one owner. Test partial/truncated replies; remember that Resend SDK success with a valid message ID proves acceptance only, never recipient delivery.

Use `httpclient.New` / `httpclient.Restrict` directly when you need response headers, streaming transports (`httpclient.StreamingTransport`), or custom header limits, always closing every body and registering cleanup even on partial assembly errors. Map failures to fixed safe categories in adapters—never log raw provider errors, URLs, credentials, payloads, or responses. Lost replies leave external effects unknown; verify the provider's idempotency key, payload rules, and retry window before repeating any write, because a single client call can already have reached the provider ([ADR 012](../decisions/012-runtime.md)).

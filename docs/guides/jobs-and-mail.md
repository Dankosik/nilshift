# Background Jobs and Email

[Building a service](../building-a-service.md) · [Quickstart](../quickstart.md) · [Delivery profile ADR](../decisions/005-delivery-profile.md) · [Messaging architecture](../architecture/messaging.md) · [Operations](../operations/README.md)

Use this guide to enqueue transactional River jobs, run local workers with shared maintenance plans, safely prune completed job history, and send transactional email over SMTP or Resend with durable recovery.

## Local River jobs and worker runners

Reuse the platform's mail, export, webhook, or outbox workflows whenever they match your obligation. For product-specific local work, use delayed River jobs for deadlines or periodic scans for maintenance—recording periods owed and completed in PostgreSQL whenever missed ticks matter. Keep work local unless independent subscribers need a durable fact (see [Messaging, Webhooks, and Payments](messaging-and-webhooks.md)).

Verify that the process writing the job matches the migration grants. For example, the standard export schema grants creation to the application role, so a payment worker cannot create an export inside its settlement transaction—opening a second application connection inside a worker transaction would lose atomicity.

1. **Define stable routed arguments.** Implement `jobs.RoutedArgs` with stable River kind and queue defaults available on zero-value argument structs (`internal/platform/jobs`). Reuse those defaults for registration, periodic scheduling, and selective cleanup, passing profile-selected queues consistently.
2. **Migrate and attach the producer.** Install the River schema and producer grants (`bash dev/migrations.sh add <dir> jobs-app` or `jobs-worker`). Attach an insert-only client via `producer.Attach(life, pool)` (`internal/platform/jobs/producer`) so startup and `/readyz` verify enqueue grants alongside product grants. If authorized recovery must remain available during write outages, give the lookup path its own read checks.
3. **Enqueue atomically inside the business transaction.** Insert jobs using `tx` inside the winning write transaction (`internal/platform/jobs/enqueue`) and wrap errors with `command.Required(...)` so an enqueue failure rolls back the entire change. Include due timestamps and resource revisions for renewals. A confirmed commit proves only the obligation—verify job execution and external delivery separately, and design an exhaustion policy.
4. **Register transactional local work.** For short PostgreSQL-only work, register queue concurrency, transactional apply logic, and a confirmation read via `jobs.RegisterLocal` (backed by `jobs.CompleteLocal`). Select the worker pool once at launch. The worker commits the business mutation together with River attempt completion; after an uncertain commit, it verifies both on the same database, leaving inconclusive evidence as unknown. Rebuild any product dependency tied to a previous pool, and reconcile external provider effects before retrying.
5. **Manage worker lifecycle cleanly.** Run managed workers via `jobs.Command` (`internal/platform/jobs`) over `internal/platform/worker`. Return `postgres.TableAccess.CheckAccess(ctx, pool)` directly from `Command.CheckAccess`—managed runners classify required access failures automatically. Prepare credentials and outbound clients before opening the pool (`Command.Prepare`), share one `*jobs.Registry` across mail and exports, and register product checks, clients, handlers, and optional diagnostics (`internal/platform/worker/workerhttp`). Discard the registry on registration error and treat it as frozen during execution. Failed readiness checks may leave workers consuming, so size drain time after cancellation to exceed your longest confirmation or delivery update ([starting a worker](../architecture/messaging.md#starting-a-worker)).

```go
func assemble(ctx context.Context, pool *pgxpool.Pool, cfg Config, life *proc.Scope) (*jobs.Registry, error) {
	reg := jobs.NewRegistry()
	jobs.RegisterLocal(reg, cfg.MaxWorkers, applyRenewalTx, confirmRenewalTx)
	jobs.Periodic[ScanDueArgs](reg, time.Minute)
	return reg, nil
}
```

### Shared maintenance plans

Every potential River leader—across all workers and outbox relays on the same database—must share one [maintenance plan](../architecture/messaging.md#starting-a-worker) before you enable writers:

* Declare all retained job kinds and queues (`jobs.Declare`, `jobs.DeclareKind`) and periodic schedules (`jobs.Periodic`) across every worker and relay binary on that database, even during rollbacks ([ADR 005](../decisions/005-delivery-profile.md)).
* At startup, workers verify every retained job kind and queue in PostgreSQL against the registry (including aliases). Readiness repeats live access and dependency checks without rescanning retained jobs.
* Keep argument decoders compatible with older queued payloads throughout rollout and recovery, and test leadership handoff, normal completion, and rollback on a migrated database.

## Retention and operator pruning

Workers retain finalized River jobs by default so operators can inspect decisions and reconcile gaps; always keep publication originals and acknowledgements. Decide [the last use of each record](../architecture/messaging.md#when-can-evidence-expire)—including incident investigation and point-in-time restores—before assigning cleanup ownership and approving cutoffs per job kind.

Follow the [retention and cleanup runbook](../operations/README.md#retention-and-cleanup) using `jobs.PreviewCompleted`, `jobs.PruneCompleted`, or `jobs.PruneCommand`:

* Bind each cleanup binary to its owning database and approved `jobs.CompletedScope` (`jobs.CompletedScopeFor[T]()`) at build time.
* Run cleanup with a dedicated `_cleanup` login (`postgres.NewJobCleanupPool`)—application and worker roles must not hold delete privileges on River jobs.
* **Preview** one queue and kind under a bounded deadline (`preview -f <file>`), review the count and oldest age, and then **execute** (`execute -f <file>`) to delete at most one bounded batch.
* Schedule cleanup and record progress without running workers or brokers. For example, services may prune completed draft-check jobs after reconciliation or completed payment-inquiry jobs after securing review evidence, while browser session hosts prune expired sessions through their application pool.

## Transactional email

Choose the mail assembly that matches your producer and delivery-tracking requirements:

| Requirement | Assembly |
| --- | --- |
| Local API enqueue | Attach `mailjob.Attach` (`internal/platform/mail/mailjob`) at startup. Commit delivery row and River job in the winning transaction or roll back. Use a fresh `Idempotency-Key` for each deliberate resend |
| Local delivery worker | Run `internal/platform/mail/smtpworker` (mandatory-TLS SMTP) or `internal/platform/mail/resendworker` (Resend API) with source access checks, transactional preparation, and worker-only sending credentials |
| Independent event subscriber | Combine `internal/platform/messaging/inbox/inboxmail` (`inboxmail`) with a remote sender (`internal/platform/mail/resendremote`) using generated RPC. Compute expiry from event time and validate returned identity and current eligibility |
| Recover acceptance or confirm recipient-server arrival | Enable [tracked local Resend delivery](../operations/resend-delivery.md) (`internal/platform/mail/resenddelivery`) with both queues and a signed Resend webhook endpoint for verification and replay comparison |
| Show delivery progress | Enable the profile status projection and authorize the parent resource before looking up the original delivery key |
| Act on confirmed delivery | Commit the follow-up effect or obligation inside the tracked worker's transaction callback |

Keep one ordered sequence of [migration snapshots](../decisions/011-postgres.md#reusing-platform-sql) per database (`bash dev/migrations.sh add <dir> mail-app` for local application producers, `mail-worker` alongside `inbox` for subscriber producers, `mail-status` for acceptance status views, or `mail-resend-delivery` for tracked local Resend delivery + webhooks, verified via `internal/platform/mail/mailmigrate` or `internal/platform/mail/resenddelivery/schema`). Verify schema, grants, and product tables together.

```go
enqueueMail, err := mailjob.Attach(life, pool, func(invitationID string, now time.Time) mailenqueue.Spec {
	return mailenqueue.Spec{
		DeliveryKey: "invitation:" + invitationID,
		SourceKind:  "invitation",
		SourceID:    invitationID,
		Template:    mail.TemplateRef{Name: "invitation", Version: 1},
		SendBy:      now.Add(24 * time.Hour),
	}
})
```

### Delivery identity, rendering, and submission rules

* **Identity.** Persist a stable `DeliveryKey`, `SourceKind`, `SourceID` UUID, `mail.TemplateRef` (name and version), and `SendBy` deadline. HTTP commands replay saved responses, while event redelivery checks inbox receipts. Different events reusing a delivery key must agree on source and template and preserve the original expiry.
* **Recovery.** Final delivery rows may outlive River jobs, while pending deliveries require runnable work. Missing, parked, or terminal jobs block reuse until [operator recovery](../architecture/messaging.md#quarantine-lost-final-delivery-and-transactional-redrive). Never replace a job for an uncertain send.
* **Versioned templates (`internal/platform/mail/mailtemplate`).** Reuse frozen inputs and saved source references across retries. Recheck current eligibility and render for the authorized address inside preparation; if permission has lapsed, cancel delivery with a brief safe reason, and retry only temporary lookup failures. Register and test subject, plain text, and HTML parts together with representative data. Deploy dual-version template readers before writers start emitting a new version, and retain old templates through retries, rollbacks, and recovery—unknown versions fail delivery.
* **Submission and deadlines.** Close database transactions before calling SMTP relays or Resend. Enforce the earliest of source expiry, delivery deadline, or transport timeout (SMTP rechecks expiry after potentially slow TLS/auth setup). Only the active River attempt may finalize a refusal or cancellation, and confirmed acceptance must be preserved across graceful shutdown. Ordinary Resend idempotency windows start at queue creation (even for remote sends) and can expire before first submission; tracked local Resend delivery starts at first authorization and validates original request evidence locally.

Queue acceptance proves only that the obligation was durably recorded. Timeouts cannot retract an in-flight email, and a lost SMTP reply after `DATA` can produce two copies with the same `Message-ID`. Choose your transport by duplicate tolerance and assign explicit operational ownership for [exhausted or uncertain sends](../operations/README.md#mail-acceptance-and-duplicate-risk).

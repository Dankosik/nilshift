# Operations and recovery

[Release handoff](release.md) · [Independent restore](restore.md) · [Observability decision](../decisions/006-observability.md) · [Security](../../SECURITY.md)

Portable observability artifacts (dashboards, alert rules, and read-only diagnostic SQL views) live outside `docs/` under `deploy/`. Environment owners operate collectors, metrics/log/trace storage, alert routing, backups, and access controls; services remain runnable without an external monitoring stack.

## Safety invariants

1. **Absent metrics never prove absent work.** Stopped workers, missing maintenance leaders, crash-stranded external sends, expired mandatory notifications, and missed final broker deliveries can emit zero failure counters. Verify authoritative database state before declaring queues or deliveries healthy.
2. **Aggregate alerts never authorize mutations.** Alerts narrow where to look; never retry an email, re-charge a payment, or release a reservation from an alert alone.
3. **Protect correlation data.** Keep raw keys, credentials, payloads, tokens, and unfiltered driver errors out of alerts, metrics, and shared logs. Restrict diagnostic database views to least-privilege read-only roles separate from application and worker credentials.

## Runtime and probes

* **Liveness versus readiness:** Liveness confirms the process responds and bypasses request admission and drain. Readiness confirms admission is open and required dependencies (trust material, authoritative database access, required peers) can serve real operations. Optional display caches and telemetry collectors never fail readiness.
* **Fail-closed startup:** Missing or invalid configuration, trust bundles, certificates, or required database privileges fail before opening listeners or claiming work—keep prior healthy replicas serving until the replacement passes readiness.
* **Graceful drain:** On termination signal, immediately fail readiness and refuse new work while letting admitted in-flight work settle within a bounded drain budget, then close outbound clients, flush telemetry concurrently within budget, and close database pools last. Size supervisor termination grace periods above the process shutdown budget plus ingress withdrawal time.
* **Trust and credential rotation.** Mounted certificates, CA bundles, passwords and API keys rotate through rolling replacements with overlapping trust roots. Verify fresh connections on every role before retiring old credentials. Drain callers of provider clients before closing trust. Restart processes after changing discovery addresses.
* **OIDC signing keys.** Configure issuer discovery and pin the algorithm (default RS256). For algorithm changes, publish explicit algorithm metadata and temporarily allow both. Publish a distinct new key ID, verify every replica refreshed, switch signers and retire old keys after outstanding tokens expire. Cached keys can sustain readiness and delay revocation during outages until the last successful set expires.
* **JetStream connections** reread the mounted CA bundle, client certificate and key on reconnect. Keep each file within 4 MiB and rotate the matching pair together. A local configuration failure calls for checking file access, size, PEM contents and key pairing. If the files load but the handshake fails, verify peer names and trust on both sides before assuming a broker outage.

## Go runtime and container resources

Long-running services rely on Go's native container-aware scheduler and garbage collector without in-process cgroup overrides, and emit a startup runtime log alongside optional OpenTelemetry runtime metrics so operators can verify the active envelope:

* **Memory.** Keep `GOGC` at `100` unless measured GC CPU and steady headroom justify tuning. Derive `GOMEMLIMIT` from container limit `L` in deployment templates using `min(0.90 * L, L - R_fixed)`. Reserve space for binary pages, socket buffers, page tables and GC overshoot. Start around `64–128 MiB` for static pure Go and account for extra buffers or FIPS. Never pass `100%` of `limits.memory` through Kubernetes Downward API. Kubernetes uses `Mi`, Go uses `MiB`.
* **CPU.** With CPU limits or sets, leave `GOMAXPROCS` unset for dynamic scheduling across pod resizes. Explicit values disable updates. On large nodes, pods with CPU requests alone see host CPUs. Override `GOMAXPROCS` or pin CPUs on large nodes only for measured scheduler or memory overhead. Compare `GOMAXPROCS=1` only for CPU-bound containers limited to one CPU or less with measured CFS throttling.
* **Nodes.** Prefer `madvise` or `never` for Linux Transparent Huge Pages. If forced `THP=always` inflates RSS, temporarily set `GODEBUG=disablethp=1` at deployment, never in images. Static pure-Go DNS lacks caching. Use Kubernetes `ndots:2` or node-local caching to curb search-path amplification. Set PID and file hard limits above expected concurrency and `terminationGracePeriodSeconds` above shutdown plus ingress drain time. Reserve `GODEBUG=tlsmlkem=0,tlssecpmlkem=0` for emergency deployment when legacy TLS middleboxes reject post-quantum handshakes.
* **Signals.** A GC CPU limiter alert means GC hit its cap defending `GOMEMLIMIT`, allowing heap growth toward OOMKill. Compare live heap, Go-managed memory and RSS before raising limits or fixing allocation or retention. Rising runnable counts with high scheduler waits suggest CPU saturation or CFS throttling over downstream I/O. Check cgroup throttling alongside runtime metrics.

## HTTP and RPC failures

Separate four failure classes before acting—each requires a different response:

* **Access refusal:** Authentication or authorization denied before execution. Inspect token profile, issuer trust, scope, peer mTLS identity, or current resource membership; never loosen authorization or restart replicas to mask denials.
* **Overload or drain:** Process admission limits reached or graceful shutdown in progress. Confirm whether replicas are draining, inspect downstream pool or peer saturation, and preserve idempotent replay paths while shedding new writes.
* **Dependency or trust-source failure:** Required upstream peer, identity provider, or authorization store timed out or became unavailable. Separate caller budget exhaustion (check upstream latency first) from peer outage; optional preview paths may degrade explicitly while required operations fail closed.
* **Unknown write outcome.** A connection drop or timeout after commit dispatch or during a downstream write cannot prove rollback. Correlate the operation reference across logs and authoritative primary receipts. Retry only the original request with its original key while receipt retention is guaranteed. Otherwise [reconcile the original operation](../decisions/004-contracts.md#client-recovery).

## Worker probes

Choose how to observe the worker and who can reach diagnostics. Workers open no diagnostic listener by default. If a profile requires a listener, it must bind before work starts. A bind failure prevents intake. Unexpected listener loss withdraws readiness and starts a bounded shutdown. Configure the supervisor to restart a failed process.

Lost grants or broker connections can fail readiness while consumption continues. Check API and worker separately. Connectivity cannot prove publish rights. After repair verify readiness on the same process, trace a fresh operation to completion and reconcile backlog separately. Check exhausted attempts, deadlines and provider evidence before retrying uncertain sends or charges.

## Database and pool failures

Never treat connection-pool exhaustion as a SQL error, and never raise pool limits above cluster connection budgets (which must cover overlapping rollout replicas, workers, dedicated listener sessions, migrations, and operator reserve):

* **Pool saturation:** Distinguish slow connection construction (TLS/network/authentication stalls) from queries holding all pool slots. Inspect active database sessions and lock blockers before adjusting limits.
* **Operation and commit errors:** Separate statement/lock timeouts, serialization or deadlock rollbacks (confirmed non-commit), revoked privileges or non-primary targets, transport drops, and post-dispatch commit uncertainty.
* **Lost commit replies:** Verify durable state over a fresh primary connection using the original scoped idempotency key before retrying or initiating compensating actions.

### Migration failures

When a migration run fails, the migrator exits with status 1. Read the first word on stderr as the category. For example, `migration_failed stage=goose version=2 sqlstate=42703` identifies an undefined column in migration 2. Match the version to the numeric filename prefix in the same binary's offline `--plan`. Earlier migrations may already have committed.

The stage distinguishes connection setup (`connect`), advisory lock operations (`lock`, `unlock`), queue schema updates (`river`) and service migrations (`goose`). The migrator omits the version when Goose cannot identify a failed migration and the SQLSTATE when no valid server code is available. It keeps SQL, parameter values, paths and server messages out of stderr.

A session or history failure can identify the migration in progress. Its version alone cannot establish whether the changes committed. A failed postcondition query can report a SQLSTATE even on a run with no pending files.

Check the recorded history and any effects of nontransactional statements before retrying. Preserve applied snapshots. If an unapplied file needs a correction, rebuild the migrator after editing it. Rerun with normal migrator credentials. Never replay the SQL as an administrator to diagnose a failure.

## Optional display cache

Roll out to a few replicas first. Compare successful responses and latency, refusals, database pool waits, write latency and readiness against direct reads under the same load. Include cold starts and the largest overlapping replica count. If service degrades, disable the cache and retain both admission limits. If coalescing itself causes problems, switch the display to independent bounded reads.

* **Outage and recovery.** Invalid local cache settings block startup. With valid settings a remote outage permits bounded source reads. A warm cache cannot restore readiness when the required database fails. Resume filling through ordinary misses after recovery and avoid a bulk warm-up.
* **Configuration.** Keep the endpoint, ACL user, credential and trust files, and connection limit in service configuration. Remove transport timeout overrides before upgrading. The client sets those bounds. Restrict the display role to `GET` and `SET` on its own keys once all replicas use expiration alone.
* **Diagnosis.** Redacted warnings identify invalid copies, permission denials and command failures. Consecutive lookup timeouts and transport errors produce one warning per client. Metrics still count every command. Compare readers, source attempts, admission refusals, cache outcomes and command durations against HTTP outcomes and actual SQL. A source refusal prevents the projection query. Per-reader access checks can still use the pool.
* **Write recovery.** Retry an uncertain write under the original key. A receipt can confirm the write while a stale display survives. Check the primary directly. TTL starts at insertion, including when a read started before the commit and filled the cache afterwards.
* **Format changes.** Verify compatible builds can read each other's copies in both directions. Give incompatible formats separate namespaces, read only the active format and let retired copies expire. Preserve separation on rollback.
* **Previously shared sources.** Before reusing keys once shared by independent sources, stop all old writers and drain unfinished fills, then wait out the full remaining lifetime of their copies or use clean isolated stores. Keep immutable and database-backed readers separate, including any rollback build that still uses the shared keys.
* **History changes.** After an [independent restore](restore.md), isolate old writers and pending fills from the new history. Use a clean namespace or a separate empty Valkey with fresh credentials. Point every serving replica there before reopening reads. Roll back the binary against that same clean history. Disable caching if the previous binary cannot use it.

## Retention and cleanup

1. **Upgrade workers first.** Replace or stop all workers and relays that could expire history. Block old leaders. Queue pauses leave maintenance running. Verify replacements retain finalized jobs and start without deletion rights, then apply the forward grant correction. Older workers require those rights even for readiness and cannot restart after revocation. Keep a compatible rollback build.
2. **Separate access.** Verify applications and workers cannot delete jobs. For selective cleanup grant a dedicated database-named login with suffix `_cleanup` access in the owning database. Use a separate login for webhook recovery. River locks candidates, requiring read, delete and a column update privilege. The grant covers the whole table. Restrict its credentials to the approved procedure.
3. **Preview under a deadline.** Approve a finalization cutoff in the past after checking [recovery windows](../architecture/messaging.md#when-can-evidence-expire), clock differences and investigation holds. Suspend cleanup if new holds could race deletion. A preview counts all eligible completed jobs for the exact queue and kind, including busy rows. The oldest eligible age measures seconds past the cutoff. The preview neither reserves rows nor authorizes deletion.
4. **Execute one bounded batch.** Supply approved cutoff, scope, deadline and size. Retire Orders draft checks and Payments reconciliation checks. Keep settlement and publication jobs. Even empty inquiry targets can trigger provider lookup. Verify durable review state and references for automatic and addressed inquiries. Browser uses primary time and application rights to prune expired sessions then expired logout records in separate batches. Preview and deletion counts cover only sessions. Schedule even after empty previews.
5. **Track progress.** Record duration, confirmed deletions and last successful execution. Retry selection later because even empty batches can skip locked rows. Inspect unknown commits before retry. Stop future calls and cancel active callers on schema or permission errors, unexplained gaps or pressure on latency, WAL, replicas or vacuum.

Orders and Payments fix database and eligible job type at build time. Provide separate cleanup PostgreSQL configuration with positive millisecond timeout, approved RFC 3339 finalization cutoff and batch size. Keep credentials and approvals outside application deployments. Run `preview -f <file>`, review, then `execute -f <file>`. Each call opens its own pool and exits after one operation. Inspect unknown commits before executing again.

### Read the signals

* **Cost and progress.** When refreshing diagnostics, replace the completed-history view and reapply its reader grant in one transaction. Track completed history by queue and kind separately from due work and leader liveness. Compare retained counts and age to the service preview and confirmed batch results. Preview, cancellation and missing observations cannot advance the last successful execution.
* **Gaps.** Identify expected obligations. Verify the bound Orders job. Compare snapshots against authoritative state and reconcile increments at source when completeness matters. For Payments verify one settlement mode covers all retained facts in release history before supplying it to diagnostics. Reconcile mixed histories by period. Current declarations cannot prove past obligations. Invitations cannot establish coverage alone. Verify original bytes, broker history and subscriber effects separately.

Rollback preserves committed deletions. Keep any build that could expire required evidence or reject a retained kind fenced and repair forward.

For Invitations, inspect the recorded migration history before enabling delivery tracking. Databases that installed tracking before the worker grant correction must keep the existing tracking migration plan. Use the standard tracking plan for fresh databases and those adding tracking after the correction. Both plans retain the original checksums of applied migrations. Never switch plans on an existing tracking installation.

## Jobs and delivery recovery

For signed deliveries, distinguish [a receipt awaiting a decision](webhook-redrive.md) from [a missing notification](webhook-gaps.md). Start with the verified source and event identity. Stop both recovery paths if local history may have rolled back.

Inspect authoritative state before authorizing any repair—never mutate queue rows manually or auto-replay malformed records:

* **Stalled or exhausted local jobs:** Check maintenance leader liveness, overdue queue age, and retained discarded or cancelled rows directly in the owning database. Separate transient pre-dispatch failures from post-dispatch uncertainty.
* **Payment uncertainty:** Hold dependent business state (such as reserved stock) and query the gateway under the original stable reference before retrying or confirming settlement.
* **Outbox and broker delivery:** Verify retained publication jobs, retained broker stream history (using standard NATS stream inspection tooling), and subscriber inbox receipts independently. Republishing uses original immutable bytes and event identity only after confirming absence within surviving history.
* **Subscriber retries** report processing and broker failures separately. For a serialization rollback, allow redelivery. For a permission denial, restore the intended grants. When a commit reply or broker acknowledgement is lost, check the receipt and durable consumer position before intervening. A failed retry notification can accompany a processing failure, and neither diagnostic proves that another delivery will arrive.
* **Subscriber quarantine and redrive.** Track unresolved age. Check producer obligations and stream history for exhausted or missed deliveries. Preserve original coordinates and bytes. Fix the cause, authorize replay and require subscriber verification of decisions and work before closure. Investigate uncertainty on the primary. Discard cannot prevent later live delivery.
* **Independent store rollback:** Whenever any database, broker stream, or durable consumer may have rolled back or diverged in time, stop writers and follow [Independent restore](restore.md).

### Ticket reassignment recovery

Deploy export workers supporting narrower grants before expanding schema and updating roles. Install compatible readers, switch all assignment writers including manual changes and record coverage start. Earlier authors may be unknown. Roll back with a compatible writer or close HTTP and RPC reassignment. Preserve readers for every retained receipt and history format.

After lost replies or `500 outcome_unknown`, replay only the original tenant, employee, key, ticket, recipient and expected revision. For RPC convert quoted HTTP keys to unquoted canonical lowercase UUIDs. The example has no automatic expiry. Recovery requires current access, receipts and facts in the same deployment. Stop automatic writes on uncertain retention or continuity. After conflicts reread and obtain a new decision before changing preconditions.

With authorization, check scoped receipt and intent on the primary. Match tenant, ticket and resulting revision to history. Verify actor and transition. Replay returns the original decision even after reassignment. An `op_ref` only narrows candidates. Missing rows or denied replay cannot prove rollback. On conflicting evidence suspend automatic writes and reconcile on the primary. Exclude keys, tokens and personal data from diagnostics.

Restore state, receipts and facts from one consistent database snapshot. Reapply subsequent deletions and reconcile any gaps before reopening writes. Recovery from lost replies and API restarts exercises retained data. It does not establish disaster recovery from backups.

### Ticket export recovery

Migrate legacy Tickets exports to shared storage during downtime. Drain and stop API and workers, retire the dependent diagnostics view and take a recoverable backup. Rehearse copying retained files and decisions and converting queue kinds within time and space budgets. Stay stopped throughout. After interruption verify the ledger and retry migration. After the first schema commit recover forward or restore the full pre-cutover database before running old binaries.

Binding requests to existing shared runs also requires downtime. Stop writers and workers and verify a recoverable backup. Match each run to exactly one original owner receipt. Reconcile missing, ambiguous or incorrect links before migration. Identical filters cannot prove original associations. Check trusted history. Migration rewrites retained inputs and preserves accepted IDs. Recover forward after commit.

Install the queue projection before shared read-only export diagnostics and grants. Replace ticket-specific monitoring. Verify receipts, files and pending job links before starting workers and reopening admission. After uncertain restore stop API, workers and all maintenance leaders until queue history, runs, receipts and revocations reconcile. Admission pauses still allow publication and cleanup.

Use the read-only export diagnostics alongside the River leader and backlog views. If the leader is absent or due work is accumulating, restore compatible workers before interpreting pending age. All Tickets workers can lead and run both generation and periodic maintenance. Leader acquisition starts a fresh scan. A missed scan leaves obligations in the database.

Exports own outcomes. Investigate missing or mismatched jobs, parked jobs without release and terminal jobs without publication. River recovers interrupted attempts. Reconciliation closes stranded exports. Stopped attempts cannot publish late. Age alone cannot prove failure. Verify uncertain runs and matching jobs on the primary. Final failure requires a new user request.

Track cleanup delay separately. Expiry ends download access immediately. Maintenance releases expired bytes in batches and preserves the decision and receipt. Treat premature loss as a storage incident. Do not regenerate a file under the old identity.

### Enabling provider notifications

| Profile | Before enabling the endpoint | Processes and access |
| --- | --- | --- |
| Test Stripe | Provision a fresh `paystripe` database with separate application, worker and [webhook credentials](stripe-test.md#separate-public-intake-from-payment-commands). Apply the Stripe migration for the chosen settlement mode. As the migration owner, record the single approved test account in `app.stripe_profile`. Keep the account fixed for the life of the database. | Keep payment commands on loopback. Expose only `POST /webhooks/stripe` on the dedicated HTTPS listener. Use distinct restricted test keys for execution and read-only inquiry. Run the executor, reconciliation worker, notification worker and, in event mode, the relay. |
| Invitations with Resend | Enable [single-recipient tracking](resend-delivery.md) on top of local mail. Configure one stable source identifying Resend, account, environment and subscription. Use the same source and versioned recipient comparison keys for intake and sending. | Mount `POST /webhooks/resend` beside the protected API. Give the API the Svix verification keys. Give the mail worker a sending key. It processes acceptance and delivery receipts without provider read access. |

Use the [reader-first release order](release.md#enabling-signed-deliveries). Never share demo and Stripe logins. A missing test account or a mismatch stops execution. In the Stripe test profile, the local token selects a single test method. Require a separate approval and a new design before accepting real payment credentials.

Rotate endpoint signing keys independently of recipient comparison keys. Add each new comparison key under a fresh version on all participating processes before retiring an older one. Retain the versions needed to compare outstanding deliveries and late replays. A delivery to one recipient's server proves neither a read nor delivery of a later resend.

### Mail acceptance and duplicate risk

Configure mail providers with a lowercase DNS name or a canonical destination IP. Supply the SMTP host and port separately. For Resend, use an HTTPS base URL without credentials, query or fragment. When startup reports a provider and field, check that setting at its source and keep its value out of logs.

Mail concurrency applies per worker process. Account for all replicas when sizing database pools and planning provider capacity. Enforce shared sending quotas separately because a concurrency limit cannot bound requests per second.

For [transactional email](../building-a-service.md#send-transactional-email), check worker compatibility before enabling a new template version. Keep every version needed by queued work when rolling back. The delivery deadline bounds the send context even when the source supplies no additional expiry. SMTP greeting and authentication can still wait for the configured transport timeout. The client checks the context again before submitting the message.

`sent` means provider or SMTP relay acceptance. Recipient delivery needs independent evidence. Acceptance can precede worker reply or receipt commit, leaving pending, failed or cancelled rows. Attempts count local outcomes including preparation failures and may miss crashes after submission.

Choose the transport according to the product's tolerance for duplicates.

* **Resend HTTP** keys requests by delivery ID. [Resend documents a 24-hour window](https://resend.com/docs/dashboard/emails/idempotency-keys) for identical requests to recover original acceptance. Ordinary local and remote workers stop at the earlier of product deadline or window from delivery creation, including queue time before first attempt. Review expired mandatory notices after outages. [Tracked local delivery](resend-delivery.md) starts at first authorization and checks request evidence before retry. Direct clients own retry horizons.
* Preparation repeats. Preserve account, sender settings, recipient, template version, inputs and rendered content across retries and rollouts. In-flight same-key requests or explicit temporary rate limits with positive `Retry-After` stay pending without spending failure attempts. Repeated short waits back off. Workers wake at expiry if waits exceed the window. Parameter changes cause terminal conflicts. Unconfirmed submissions consume attempts.
* **SMTP** derives Message-ID from the delivery ID and sender domain for correlation. If the relay accepts the message and its final reply is lost, a retry can submit a second copy with the same Message-ID. [SMTP acceptance](https://www.rfc-editor.org/rfc/rfc5321.html#section-6.1) provides no general deduplication guarantee.

Check provider limit counts and requested delays against pending mail deadlines. Sustained throttling can put delivery at risk even when the queue reports no failed attempts. Unknown limits and throttling without a usable delay consume failure attempts.

For a known quota reset, River schedules the next attempt after both the reset and any longer provider delay, with a small spread to avoid simultaneous retries. Resend uses [UTC calendar windows](https://resend.com/docs/api-reference/usage/retrieve-usage). A successful deferral preserves the job's failure budget. If the delivery window closes first, the worker wakes to expire the delivery. Database failures still count as failures.

The quota alert reports recent provider refusals. It can clear while deliveries are still blocked. Compare the read-only mail backlog with the River jobs view using the matched job ID. Check pending deliveries with no runnable job or with a next attempt at or after the delivery deadline. Escalate mandatory notices at risk to their owner immediately.

River schedules retries. Forced retries or crashes before delay recording can advance provider calls. Workers recheck expiry and eligibility. Before authorizing early retry confirm provider availability, elapsed explicit delay and original job still pending. Never bypass refusal by editing jobs or replacing deliveries.

For [invitation resends](release.md#invitation-resends), the command receipt and original `202` confirm acceptance into the queue. `Location` identifies the invitation. Loss of the creator's membership alone leaves accepted mail eligible. Revoking the invitation before preparation cancels the delivery without a provider call on that attempt.

Match pending and failed deliveries to queue state in the read-only backlog. Include expired mandatory notices for product source kinds. The view omits `cancelled` deliveries marked `revoked`, which River may show as `completed`. With authorization check status, reason, deadline and completion by delivery ID. Escalate missing access or evidence to the owner. Empty queues cannot prove acceptance.

To pause all mail, stop all relevant workers and disable restarts. This also pauses initial emails. Already prepared calls can still proceed. Account for active attempts, preserve queued work and deadlines, then resume with compatible workers.

For an uncertain result, keep addresses, message bodies, raw job data and provider replies out of incident reports.

1. Reconcile the original submission and any stored provider receipt against provider or relay records. Leave eligible retries to the existing job within its attempt limit, including any provider retry delay. A missing or discarded job requires investigation.
2. Stop further sends when permission is revoked or `send_by` expires. Each preparation checks current eligibility. A revocation after that check or a deadline after dispatch cannot recall an in-flight message. Escalate an unmet mandatory notice to its owner.
3. If acceptance is uncertain, parameters changed or the deduplication window may have elapsed, escalate before authorizing any additional send. Preserve the original evidence. Never rotate the key, switch transports or extend the deadline to bypass a refusal.

### Payments settlement mode

The release owner chooses `local` for standalone settlement or `events` when settlement must also enqueue publication. Run the matching migrator before starting workers. Check the declaration and read-only worker access on every release. Trace a payment through its fact and any required publication and reservation decision.

The ordinary and Stripe profiles share a baseline. Only the isolated Stripe database receives provider bindings and execution permissions. The selected mode is part of migration history. To change it, drain outstanding work, preserve the original history and append a product migration under release authority. Keep readers for retained obligations.

Both ordinary and test-provider event databases commit each fact with its original publication job and permanent job/envelope binding. Applications cannot access bindings. Workers and relays share read and insert rights on facts and bindings without update or delete. Relay checks catch missing or inconsistent history, even identical bytes under another job. They cannot prove independence from a writer controlling both histories.

Before changing evidence pause relay delivery and fence all writers including inquiries and webhook workers. Install and verify binding schema first. Hold unbound obligations. Under exclusive repair authority match original jobs and bytes to immutable facts, approved destinations, provider evidence and surviving downstream receipts. Record payment times at database precision. Check full original Protobuf digest and stream separately. Preserve bytes. Bind only proven originals with unique job identity. A surviving queue digest alone cannot establish provenance. Escalate gaps to Payments.

Check active job bindings before restart. Gaps block relay startup. Before sending, the relay rechecks fact, contract, job and digest. Hold missing or mismatched evidence for investigation before redrive. Preserve bytes. Retry temporary read failures within job budget. Check broker and consumer history separately after lost acknowledgement.

Rollback requires a build that enforces the declared mode and understands every retained obligation. After the first bound publication, keep writers that omit bindings fenced. If no compatible release is available, keep processing stopped and repair forward. Never reconnect an unchecked binary or edit the migration ledger to force a profile change.

### Overdue payments

Investigate pending payments without an active settlement job separately. The saga view reports their age from acceptance. Missing or terminal work alone cannot prove that a sender ran or that a replacement is safe. Inspect the original command, job history and provider evidence before recovery.

A dispute about a payment blocks dispatch, polling decisions and targeted reconciliation on that payment. An ordinary review marker alone still permits targeted reconciliation. Inspect the dispute alongside the original fact. A dispute about the contents of a webhook stops that receipt only. Independent inquiry may still establish the payment outcome.

Confirmed processing keeps the reservation held. The transition clears the payment token because only status inquiries are allowed from this point.

The settlement worker defers its next status inquiry without spending a retry attempt. A provider adapter can specify a positive delay with each processing response. Otherwise the worker uses the service default. Choose a delay that fits provider limits and the number of payments in flight.

Dispatch deadlines bound charge authorization. First confirmed processing opens a separate 15-minute polling window even after dispatch expiry. Later replies and restarts preserve it. Cap delays at remaining time. In-flight inquiries can still establish terminal results. Job completion alone cannot prove settlement.

Payments owns review. The read-only saga view measures overdue time from polling deadline when present, otherwise from dispatch deadline for uncertain or reviewed payments. Overdue payments without live settlement jobs get one automatic status inquiry even without queue history. Scans take one unlocked payment at a time. Set cadence by backlog and provider limits.

Mark for review before provider contact. Hold reservations on interruption or inconclusive results. After recovery an authorized Payments operator can enqueue status-only River reconciliation by original payment ID. Verify terminal fact, required publication and reservation decision separately. Escalate missing or conflicting evidence to the provider.

A status inquiry can complete while the provider is still processing the payment. The payment stays under review and the reservation stays held. Use the payment record to track unresolved cases even after completed inquiry jobs have been pruned.

The generic executor authorizes one charge. A crash after authorization can leave a payment uncertain even when no request reached the provider. Keep the reservation held and investigate against the original provider reference. Missing evidence, an expired deadline and a stopped job give no permission to charge again. The [Stripe test profile](stripe-test.md) has its own recovery protocol for creating an unconfirmed intent.

A verified result commits with its fact and any required publication. The execution job can finish later. If interrupted, its next attempt reads the terminal payment and exits. A late observation for another charge opens a dispute and preserves any previous decision. To redeliver a notification, recover the original publication with its event identity.

The schedule starts on leader acquisition. Keep compatible readers for every leader role once new jobs or review markers exist.

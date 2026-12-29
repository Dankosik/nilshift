# Operations and recovery

[Release handoff](release.md) · [Independent restore](restore.md) · [Observability decision](../decisions/006-observability.md) · [Security](../../SECURITY.md)

Find dashboards, alerts and read-only SQL views in `deploy/` outside `docs/`. Environment owners manage collectors, signal storage, alerts, backups and access. Services run without external monitoring infrastructure.

## Safety invariants

1. **Verify durable state.** Zero failures can hide stopped workers, absent leaders, stranded sends, expired notices or lost final deliveries.
2. **Alerts guide investigation only.** Never resend, recharge or release reservations on alerts alone.
3. **Restrict diagnostics.** Give views dedicated least-privilege read-only roles. Exclude raw keys, credentials, payloads, tokens and driver errors from shared signals.

## Runtime and probes

* **Startup.** Invalid configuration, trust, certificates or database rights block listening and intake. Keep healthy predecessors serving until replacements are ready.
* **Probes.** Liveness checks responsiveness through drain without admission. Readiness requires open admission, usable trust, authoritative database access and required peers. Exclude optional caches and collectors.
* **Drain.** On termination withdraw readiness and refuse work. Within budget drain admitted work, close clients, flush telemetry concurrently and close pools last. Allow supervisor grace beyond ingress withdrawal plus shutdown.
* **Rotation.** Roll mounted certificates, roots, passwords and API keys with overlapping trust. Verify fresh connections per role before retiring credentials. Drain provider calls before closing trust. Restart after discovery address changes.
* **OIDC.** Discover issuer keys and pin algorithm (default RS256). During algorithm changes allow both with explicit metadata. Publish distinct key IDs, verify refresh everywhere, switch signers and retire after token expiry. Cached sets may sustain readiness and delay revocation during outages until expiry.
* **JetStream.** Reconnect reloads CA, client certificate and key (4 MiB each). Rotate pairs together. For load failures check access, size, PEM and pairing. For handshake failures check peer names and mutual trust before blaming the broker.

## Go runtime and container resources

Long-running processes use native container scheduling and GC without cgroup overrides. Verify settings in startup logs and optional OpenTelemetry metrics.

* **Memory.** Keep `GOGC` at `100` unless measured GC CPU and steady headroom justify tuning. Derive `GOMEMLIMIT` from container limit `L` in deployment templates using `min(0.90 * L, L - R_fixed)`. Reserve space for binary pages, socket buffers, page tables and GC overshoot. Start around `64–128 MiB` for static pure Go and account for extra buffers or FIPS. Never pass `100%` of `limits.memory` through Kubernetes Downward API. Kubernetes uses `Mi`, Go uses `MiB`.
* **CPU.** With CPU limits or sets, leave `GOMAXPROCS` unset for dynamic scheduling across pod resizes. Explicit values disable updates. On large nodes, pods with CPU requests alone see host CPUs. Override `GOMAXPROCS` or pin CPUs on large nodes only for measured scheduler or memory overhead. Compare `GOMAXPROCS=1` only for CPU-bound containers limited to one CPU or less with measured CFS throttling.
* **Nodes.** Prefer `madvise` or `never` for Linux Transparent Huge Pages. If forced `THP=always` inflates RSS, temporarily set `GODEBUG=disablethp=1` at deployment, never in images. Static pure-Go DNS lacks caching. Use Kubernetes `ndots:2` or node-local caching to curb search-path amplification. Set PID and file hard limits above expected concurrency and `terminationGracePeriodSeconds` above shutdown plus ingress drain time. Reserve `GODEBUG=tlsmlkem=0,tlssecpmlkem=0` for emergency deployment when legacy TLS middleboxes reject post-quantum handshakes.
* **Signals.** The GC CPU limiter can activate even without a memory limit. Compare GC CPU share, allocations, live heap, Go-managed memory and RSS before attributing an alert to memory pressure. Rising runnable counts with high scheduler waits suggest CPU saturation or CFS throttling over downstream I/O. Check cgroup throttling alongside runtime metrics.

## HTTP and RPC failures

| Failure | Response |
| --- | --- |
| Access denied before execution | Verify token profile, issuer, scopes, mTLS identity and membership. Never mask denial by restarting or weakening access |
| Saturation or drain | Check drain status, pools and peers. Shed new writes while preserving replay |
| RPC resource exhaustion | Check request and reply sizes as well as admission. A handler can succeed before sending its reply fails. Use the owner's transaction evidence to determine the write outcome |
| HTTP 499 after cancellation | The caller left before the service produced a response. Check the operation outcome separately. A disconnect cannot establish rollback |
| Dependency or trust outage | Compare upstream latency with remaining time before blaming peers, identity providers or authorization stores. Explicitly degrade optional previews. Fail closed elsewhere |
| Write interrupted after commit dispatch or during downstream call | Timeout or disconnect cannot prove rollback. Match logged reference to primary receipts. Retry unchanged request and key only under guaranteed retention. Otherwise [reconcile the original operation](../decisions/004-contracts.md#client-recovery) |

## Worker probes

Restrict diagnostic access. Workers default to no listener. Required listeners must bind before intake or startup fails. Unexpected loss withdraws readiness and triggers bounded shutdown. Configure supervisor restart.

Lost grants or broker connections may fail readiness without stopping consumption. Check API and worker independently. Verify publish rights beyond connectivity. After repair check the same process, trace new work and reconcile backlog. Check attempts, deadlines and provider evidence before retrying uncertain effects.

A broker permission refusal withdraws subscriber and relay readiness for that connection. Restore the grant and reconnect or restart the worker. Verify actual delivery after reconnect. A connected client alone cannot prove authorization.

## Database and pool failures

Budget cluster connections across overlapping replicas, workers, dedicated listeners, migrations and operator reserve. Never exceed that budget.

* **Pool exhaustion.** Check sessions and blockers before resizing. Distinguish slow TLS, network or authentication from queries occupying all slots.
* **SQL and transport.** Separate statement and lock timeouts, confirmed serialization or deadlock rollbacks, revoked privileges, wrong primary and connection loss.
* **Uncertain commit.** Check durable state by original scoped key on a fresh primary connection before retry or compensation.

### Migration failures

Exit 1 reports the category first on stderr. In `migration_failed stage=goose version=2 sqlstate=42703`, migration 2 references an undefined column. Match version to the filename prefix in that binary's offline `--plan`. Earlier changes may have committed.

Stages identify setup (`connect`), advisory locking (`lock`, `unlock`), queue schema (`river`) and service SQL (`goose`). Output excludes SQL, values, paths and server messages. Unidentified versions and invalid or unavailable server codes are omitted. Postconditions can report SQLSTATE even on no-op runs. If session cleanup also fails, `cleanup=migration_session` accompanies the original failure. Confirm lock release before retrying.

A session or history error can name a version without proving commit. Inspect history and nontransactional effects. Preserve applied snapshots. Rebuild after correcting unapplied files. Retry with migrator credentials. Never replay as administrator for diagnosis.

## Optional display cache

Pilot under equal load against direct reads including cold starts and maximum rollout overlap. Compare success rates, latency, refusals, pool waits, writes and readiness. On regression disable cache while preserving both limits. If sharing hurts, use bounded independent reads.

| Situation | Action |
| --- | --- |
| Configuration | Set endpoint, ACL user, credential and trust files and connection limit. Remove timeout overrides before upgrade. Once every replica relies on expiry, allow only `GET` and `SET` on display keys |
| Outage | Invalid settings block startup. Remote cache failure permits bounded source reads. Warm hits cannot restore database readiness. Refill on ordinary misses |
| Diagnosis | Check redacted warnings for invalid copies, denials, certificate verification failures and server errors. Consecutive lookup timeouts and transport errors warn once per client. Command metrics exclude local encoding failures before dispatch. Compare readers, source attempts, refusals, cache outcomes and durations to HTTP and SQL. Refused loads skip projection SQL but access checks may still query |
| Uncertain write | Retry with original key and verify primary. Even confirmed writes can leave stale displays. TTL begins at insertion including late fills |
| Format change | Test compatibility both ways. Isolate incompatible namespaces through rollback. Read only active format and expire old copies |
| Previously shared keys | Before reuse stop old writers, drain fills and wait out remaining lifetime or use clean isolated stores. Separate immutable and database readers through rollback |
| After [independent restore](restore.md) | Isolate old writers and fills. Move all replicas to a clean namespace or empty Valkey with fresh credentials before reopening. Preserve clean history on rollback or disable caching |

## Retention and cleanup

1. **Replace workers.** Stop or replace every worker and relay capable of expiring history. Prevent old leadership. Queue pauses leave maintenance active. Verify retention and startup without deletion rights before correcting grants. Older builds need deletion even for readiness. Retain a compatible rollback build.
2. **Separate access.** Verify that application and worker roles cannot delete jobs. For approved cleanup, use a dedicated login named after the database with suffix `_cleanup`. Grant it table-wide read and delete on River jobs plus column update for row locks. Keep webhook recovery separate.
3. **Preview.** Approve a past cutoff considering [recovery windows](../architecture/messaging.md#when-can-evidence-expire), clock differences and holds. Suspend cleanup if holds can race deletion. Under deadline count completed jobs per queue and kind including locked rows. Oldest age measures seconds beyond cutoff. Preview neither reserves nor approves rows.
4. **Execute.** Review then delete one bounded batch. Orders targets draft checks, Payments reconciliation checks. Preserve settlement and publication. Check durable review state and references even for automatic inquiries. Empty targets can trigger provider lookup.
5. **Track.** Record duration, confirmed deletions and last successful execution. Even empty batches can skip locks. Revisit later. Inspect unknown commits before retry. Cancel active and future calls on schema or permission errors, unexplained gaps or pressure on latency, WAL, replicas or vacuum.

Orders and Payments bind database and kind at build time. Configure separate cleanup PostgreSQL access, positive millisecond timeout, RFC 3339 cutoff and batch size. Keep approvals and credentials outside deployments. Run `preview -f <file>` then, after review, `execute -f <file>`. Each opens its own pool and exits.

Browser uses the application role and primary database clock. Prune expired sessions, then expired logout records in separate batches. Counts cover only sessions. Schedule cleanup even after empty previews.

### Read the signals

* **Progress.** Replace completed-history view and reader grant atomically. Track completed counts and age per queue and kind against preview and confirmed batches, separately from due work and leadership. Preview, cancellation or missing observations never advance last success.
* **Gaps.** Check bound Orders jobs. Compare snapshots and required increments with authoritative state. Confirm retained Payments facts share one settlement mode from release history before configuring diagnostics. Reconcile mixed modes by period. Current declarations and Invitations alone cannot prove coverage. Verify original bytes, broker history and subscriber effects separately.

Rollback preserves deletions. Fence builds that expire evidence or reject retained kinds. Repair forward.

Check Invitations migration history before enabling tracking. Use the existing plan if tracking predates the worker grant correction, the retained plan if tracking followed that correction but preceded the job attempt guard, and the standard plan for new tracking. Preserve checksums and never switch installed tracking plans.

## Jobs and delivery recovery

Verify authoritative state before repair. Never edit jobs manually or automatically replay malformed records. If any database, stream or durable consumer may have diverged, stop writers and both webhook recovery paths. Follow [Independent restore](restore.md).

| Symptom | Check |
| --- | --- |
| Signed delivery | Verify source and event identity. Distinguish [a receipt awaiting a decision](webhook-redrive.md) from [a missing notification](webhook-gaps.md) |
| Stalled jobs | In the owning database, verify the River maintenance leader is active. Check overdue queue age and retained discarded or cancelled jobs. Separate pre-dispatch failure from later uncertainty |
| Uncertain payment | Hold dependent state. Inquire by original gateway reference before retry or settlement |
| Missing publication | Compare retained jobs, NATS stream history and inbox receipts independently. A late report from an older relay without attempt protection can leave a rescued job eligible for retry alongside a valid publication acknowledgement. Confirm absence within surviving history before republishing original bytes and ID |
| Subscriber failure | Separate processing and broker errors. Restore missing grants. After lost commit replies or ACKs check receipts and consumer position. Temporary failures, including serialization rollbacks, leave messages unacknowledged. Check ACK deadlines and delivery limits |
| Quarantine | Monitor unresolved age. Check obligations and retained stream for missed or exhausted deliveries. Preserve bytes and coordinates. Investigate uncertainty on primary. Fix cause, authorize replay and verify subscriber decision and work before closure. Discard cannot prevent live delivery |

### Ticket reassignment recovery

Deploy export workers supporting narrower grants before expanding schema and updating roles. Install compatible readers, switch all assignment writers including manual changes and record coverage start. Earlier authors may be unknown. On rollback retain compatible writers or close both HTTP and RPC reassignment. Preserve all retained formats.

After reply loss or `500 outcome_unknown` reuse tenant, employee, key, ticket, recipient and expected revision. Convert quoted HTTP keys to unquoted lowercase canonical UUIDs for RPC. The example never auto-expires. Replay requires current access, receipts and facts in the same deployment. Version conflicts require rereading and a new decision.

Verify authorized receipt and intent on primary against history by tenant, ticket, resulting revision, actor and transition. Replay returns the original assignment decision. An `op_ref` only locates candidates. Absence or denial cannot prove rollback. Exclude keys, tokens and personal data from diagnostics.

Stop automatic writes on uncertain retention, gaps or contradictions. Reconcile on primary. Restore state, receipts and facts together and reapply later deletions before reopening. Restart and lost-reply tests cannot prove backup recovery.

### Ticket export recovery

Both upgrades require downtime, stopped writers and workers and a recoverable backup.

* **Legacy storage.** Before moving Tickets to shared storage, drain API and workers. Retire dependent diagnostics. Rehearse file and decision transfer and queue conversion within time and space budgets. Stay stopped. After interruption verify ledger and retry migration. After first schema commit recover forward or restore the complete original database before running old binaries.
* **Request binding.** Verify one original owner receipt per retained run. Resolve missing, ambiguous or incorrect links against trusted history. Identical filters cannot prove association. Migration rewrites inputs but preserves accepted IDs. Recover forward after commit.

Install queue projection before shared read-only diagnostics and grants. Replace ticket-specific monitoring. Check receipts, files and pending job links before restart. After uncertain restore stop API, workers and leaders until queue history, runs, receipts and revocations reconcile. Admission pauses permit publication and cleanup.

| Signal | Response |
| --- | --- |
| Missing leader or growing due backlog | Restore compatible workers before interpreting pending age. All Tickets workers generate, maintain and can lead. Leadership starts a scan. Missed scans preserve obligations |
| Missing, mismatched, indefinitely parked or unpublished terminal job | Inspect run and matching job on primary. Age cannot prove failure. River retries interruptions. Reconciliation closes stranded exports. Stopped attempts cannot publish. Final failure needs a new request |
| Cleanup delay | Track separately. Expiry ends download immediately. Batch deletion retains receipt and decision. Treat early loss as a storage incident. Never regenerate under the old identity |

### Enabling provider notifications

| Profile | Setup | Runtime |
| --- | --- | --- |
| Test Stripe | Fresh `paystripe` database, separate application, worker and [webhook credentials](stripe-test.md#separate-public-intake-from-payment-commands), matching settlement migration. Migration owner fixes one approved test account in `app.stripe_profile` permanently | Loopback commands. Dedicated HTTPS exposes only `POST /webhooks/stripe`. Separate restricted execution and inquiry keys. Run executor, reconciliation and notification workers plus relay for events |
| Invitations | Add [single-recipient tracking](resend-delivery.md) to local mail. Share a stable Resend account, environment, subscription and versioned recipient comparison keys across intake and sender | Mount `POST /webhooks/resend` beside protected API with Svix verification keys. Mail worker sends and processes receipts without provider read access |

Follow [reader-first release order](release.md#enabling-signed-deliveries). Separate demo and Stripe logins. Missing or mismatched accounts block execution. Local tokens select one test method. Require redesign and approval for live credentials.

Rotate signing and comparison keys independently. Install fresh comparison versions everywhere before retirement. Retain versions for open deliveries and late replay. Arrival at one server proves neither reading nor subsequent resend delivery.

### Mail acceptance and duplicate risk

Configure lowercase DNS or canonical IP, separate SMTP host and port or Resend HTTPS URL without credentials, query or fragment. Check startup failures by provider and field without logging values. Size pools and provider capacity across all workers. Concurrency applies per process. Enforce shared rates separately.

Before enabling a new template for [transactional email](../building-a-service.md#send-transactional-email) verify worker compatibility. Preserve queued templates during rollback. Bound submission by delivery deadline even without source expiry. SMTP connection, greeting, authentication and submission share one deadline. Worker readiness checks the source and queue database. Verify relay access separately before retiring a working sender.

**What acceptance proves.** `sent` records provider or relay acceptance only. Pending, failed or cancelled deliveries may already be accepted. Delivery counts include recorded preparation failures. A rolled-back source transaction or a crash after sending can leave the count unchanged. Install the [job attempt guard](../architecture/messaging.md#starting-a-worker) before the mail worker upgrade. Check both histories and verify delivery independently.

* **Resend.** Key by delivery ID. [Resend documents a 24-hour window](https://resend.com/docs/dashboard/emails/idempotency-keys) for identical submissions. Ordinary workers stop at the earlier of product expiry or that window from creation, including queue time. [Tracked local delivery](resend-delivery.md) measures from first authorization and checks request evidence. Direct clients own retry horizons. Review expired mandatory notices after outages.
* **SMTP.** Message-ID derives from an ASCII delivery ID and the sender domain in ASCII form. Internationalized mailboxes require relay support for SMTPUTF8. Check credentials and relay policy on authentication refusals before retries run out. An interrupted wait for acceptance counts as an unconfirmed submission. [SMTP acceptance](https://www.rfc-editor.org/rfc/rfc5321.html#section-6.1) cannot prevent duplicate copies with the same ID after reply loss. Choose transport by duplicate tolerance.

**Retries.** Preparation repeats. Preserve account, sender, recipient, template version, inputs and rendered content across attempts and releases. A parameter mismatch reported by the Resend SDK for the same key is terminal. A conflict with no recognized cause or an unusable email ID leaves submission unconfirmed.

| Signal | River behavior |
| --- | --- |
| Same key in flight or temporary rate limit with positive `Retry-After` | Pending. Count the delivery attempt but preserve the River retry budget. Back off repeated short waits |
| Known quota reset | Defer past reset and any longer provider delay with slight spread. Resend uses [UTC calendar windows](https://resend.com/docs/api-reference/usage/retrieve-usage). Successful deferral preserves budget. Wake at expiry if sooner |
| Unknown limits, unusable throttle delay, unconfirmed submission or database failure | Count failure attempts |

If a quota response crosses a UTC reset, the worker can retry in the new period after any longer provider delay. Throttling can outlast alerts. Compare refusals and delays to deadlines. Expired notices stay hidden unless the diagnostic transaction specifies mandatory source types. Join backlog and River jobs by job ID. Check pending and failed deliveries and attempts missing or due at or after expiry. Escalate threatened notices immediately.

For [invitation resends](release.md#invitation-resends) the receipt and `202` confirm queue acceptance. `Location` identifies the invitation. Creator membership loss alone leaves mail eligible. Revocation before preparation cancels that attempt without sending. The backlog omits `cancelled` rows marked `revoked`, possibly `completed` in River. With authorization check status, reason, deadline and completion by delivery ID. Escalate missing evidence or access.

**Pause and reconcile.** Stop every relevant worker and disable restarts, including initial mail. Prepared calls may proceed. Account for active attempts and preserve jobs and deadlines for compatible restart. Keep addresses, bodies, raw jobs and provider replies out of reports.

1. Match submissions and receipts against provider or relay records. Empty queues cannot prove acceptance. Investigate missing or discarded jobs. Leave eligible retries to existing jobs within attempt and delay limits.
2. Forced retries or crashes before delay recording can advance calls. Verify provider availability, elapsed delay and pending job before early retry. Each preparation checks current eligibility. Stop on revocation or `send_by` expiry. Neither recalls in-flight mail. Escalate unmet mandatory notices.
3. Preserve evidence and escalate uncertain acceptance, changed parameters or possible deduplication expiry before any additional send. Never bypass refusal by editing jobs, replacing deliveries, rotating keys, switching transports or extending deadlines.

### Payments settlement mode

Release owners choose `local` for standalone settlement or `events` for atomic publication enqueue. Run the matching migrator before workers. Verify the declaration and workers' read-only access to it every release. Trace payment through fact, required publication and reservation decision.

Ordinary and Stripe databases share a baseline. Only the isolated Stripe database receives provider bindings and execution rights. To change mode, drain work and append an authorized product migration. Preserve history and readers.

Event settlement commits fact, original job and permanent job/envelope binding together. Applications cannot access bindings. Workers and relays may read and insert facts and bindings only. Checks reject replacement jobs even with identical bytes but cannot prove independence from writers controlling both histories.

**Changing publication evidence in an existing `events` database** requires a coordinated pause.

1. Pause the relay and fence all writers, including inquiry and webhook workers. Install and verify the binding schema. Hold unbound obligations.
2. Under exclusive repair authority match original jobs and bytes to immutable facts, approved destinations, provider evidence and surviving downstream receipts. Preserve database time precision. Check full Protobuf digest and stream separately. Bind only proven originals with unique job identity. Queue digests alone cannot prove provenance. Escalate gaps to Payments.
3. Verify active bindings before restart. Gaps block startup. Relay rechecks fact, contract, job and digest before sending. Hold discrepancies and preserve bytes. Retry temporary read failures within budget. Investigate broker and consumer history separately after lost ACK.

Roll back only to verified builds enforcing mode and handling all retained obligations. Fence writers omitting bindings after first bound publication. Otherwise stop and repair forward. Never force changes by editing migration history.

### Overdue payments

| State | Action |
| --- | --- |
| Pending without settlement job | Inspect age since acceptance in saga view, original command, jobs and provider evidence. Missing or terminal work proves neither execution nor safe replacement |
| Disputed payment | Block dispatch, polling decisions and targeted reconciliation. Compare dispute and fact. Ordinary review permits targeted reconciliation. Webhook disputes block only that receipt, allowing independent inquiry |
| Uncertain dispatch | Generic execution authorizes one charge. A crash can precede sending. Hold reservation and inquire by original reference. Missing evidence, expiry and stopped jobs never authorize another charge. [Stripe test profile](stripe-test.md) separately covers unconfirmed intent creation |
| Confirmed processing | Hold reservation, clear token and allow inquiries only. Unless already under review, first processing opens a fixed polling window even after dispatch rights expire. Review, replies and restarts preserve existing deadlines. Defer without spending attempts using a positive provider delay or rate-aware default capped at remaining time. In-flight inquiries can settle later |
| Overdue | Saga view measures from polling deadline or dispatch deadline for uncertain or reviewed payments without polling. Without live settlement work, allow one automatic inquiry even without history. Scan one unlocked payment at a time. Size cadence for backlog and provider limits |

Payments owns review. Mark before inquiry. Interrupted, inconclusive or still-processing results leave reservations held. Track payments after inquiry job cleanup. After recovery authorized operators may enqueue status-only River reconciliation by original payment ID. Verify fact, required publication and reservation independently. Escalate missing or conflicting evidence to the provider.

A late empty lookup cannot undo a recorded outcome or fail its settlement job.

Verified results commit with facts and required publication. Interrupted execution resumes by reading terminal state and exiting. Job completion alone cannot prove settlement. A late different charge opens a dispute without replacing decisions. Redeliver only original publication and event ID.

Leadership starts scheduling. Keep readers compatible with all jobs and review markers on every leader.

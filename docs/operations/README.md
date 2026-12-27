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
* **OIDC signing keys.** Configure issuer discovery and pin the provider's signing algorithm. The default is RS256. Before changing algorithms, publish keys with explicit algorithm metadata and allow both algorithms during the transition. Publish the new key under a distinct key identifier, confirm that all replicas have refreshed, switch signers, then retire the previous key after outstanding tokens expire. Readiness alone can reflect a still-usable cached set during an outage. A provider outage can delay revocation until the last successful set expires.
* **JetStream connections** reread the mounted CA bundle, client certificate and key on reconnect. Keep each file within 4 MiB and rotate the matching pair together. A local configuration failure calls for checking file access, size, PEM contents and key pairing. If the files load but the handshake fails, verify peer names and trust on both sides before assuming a broker outage.

## Go runtime and container resources

Long-running services rely on Go's native container-aware scheduler and garbage collector without in-process cgroup overrides, and emit a startup runtime log alongside optional OpenTelemetry runtime metrics so operators can verify the active envelope:

* **Soft memory limit (`GOMEMLIMIT`) and `GOGC`:** Leave `GOGC` at its default (`100`) unless measured GC CPU and steady memory headroom justify tuning. Always derive `GOMEMLIMIT` in deployment templates from the container memory limit `L` with a fixed minimum headroom for non-Go memory (binary pages, kernel socket buffers, page tables, and GC soft overshoot): `min(0.90 * L, L - R_fixed)` (starting around `64–128 MiB` fixed headroom for a static pure-Go container; account for any extra in-process buffers or FIPS memory). Never pass `100%` of `limits.memory` directly via Kubernetes Downward API, and note Kubernetes `Mi` versus Go `MiB` unit syntax.
* **CPU limits versus requests-only (`GOMAXPROCS`):** Leave `GOMAXPROCS` unset whenever container CPU limits or CPU sets are configured so Go's container-aware scheduler can adjust dynamically (including across in-place pod resizes). Setting `GOMAXPROCS` explicitly disables dynamic updates. In requests-only pods without CPU limits on large nodes, Go sees host CPUs; override `GOMAXPROCS` (or pin a CPU set) only when measured scheduler or memory overhead justifies it, and similarly compare `GOMAXPROCS=1` only on CPU-bound containers with limits of one CPU or less showing measured CFS throttling.
* **Host and cluster environment:** Prefer `madvise` or `never` for Linux Transparent Huge Pages on container nodes; if nodes force `THP=always` and inflate container RSS, pass `GODEBUG=disablethp=1` in the deployment environment as a temporary mitigation rather than baking it into images. Because static pure-Go binaries use Go's native DNS resolver without a built-in cache, configure Kubernetes `ndots:2` or a node-local DNS cache to avoid search-path query amplification. Size container PID and open-file hard limits above expected concurrency, keep `terminationGracePeriodSeconds` above the service shutdown budget plus ingress drain time, and retain `GODEBUG=tlsmlkem=0,tlssecpmlkem=0` as an emergency deployment fallback only if a legacy external TLS middlebox rejects post-quantum handshakes.
* **Interpreting runtime signals:** A GC CPU limiter alert means the garbage collector hit its CPU cap trying to defend `GOMEMLIMIT` and is permitting heap growth toward OOMKill—compare live heap, Go-managed memory, and container RSS before raising memory limits or fixing an allocation/retention defect. High scheduler wait latency alongside growing runnable goroutines points to CFS CPU throttling or CPU saturation rather than downstream I/O waits; verify container cgroup CPU throttling metrics alongside runtime telemetry.

## HTTP and RPC failures

Separate four failure classes before acting—each requires a different response:

* **Access refusal:** Authentication or authorization denied before execution. Inspect token profile, issuer trust, scope, peer mTLS identity, or current resource membership; never loosen authorization or restart replicas to mask denials.
* **Overload or drain:** Process admission limits reached or graceful shutdown in progress. Confirm whether replicas are draining, inspect downstream pool or peer saturation, and preserve idempotent replay paths while shedding new writes.
* **Dependency or trust-source failure:** Required upstream peer, identity provider, or authorization store timed out or became unavailable. Separate caller budget exhaustion (check upstream latency first) from peer outage; optional preview paths may degrade explicitly while required operations fail closed.
* **Unknown write outcome.** A connection drop or timeout after commit dispatch or during a downstream write cannot prove rollback. Correlate the operation reference across logs and authoritative primary receipts. Retry only the original request with its original key while receipt retention is guaranteed. Otherwise [reconcile the original operation](../decisions/004-contracts.md#client-recovery).

## Worker probes

Choose how to observe the worker and who can reach diagnostics. Workers open no diagnostic listener by default. If a profile requires a listener, it must bind before work starts. A bind failure prevents intake. Unexpected listener loss withdraws readiness and starts a bounded shutdown. Configure the supervisor to restart a failed process.

While the process is running, a missing grant or disconnected broker can make it unready without pausing consumption. Check the worker and API independently. Broker connectivity alone cannot confirm permission to publish the next event. After restoring access, verify readiness on the same process, follow a new operation to completion and reconcile outstanding work separately. Inspect exhausted attempts, delivery deadlines and provider evidence before retrying an uncertain send or charge.

## Database and pool failures

Never treat connection-pool exhaustion as a SQL error, and never raise pool limits above cluster connection budgets (which must cover overlapping rollout replicas, workers, dedicated listener sessions, migrations, and operator reserve):

* **Pool saturation:** Distinguish slow connection construction (TLS/network/authentication stalls) from queries holding all pool slots. Inspect active database sessions and lock blockers before adjusting limits.
* **Operation and commit errors:** Separate statement/lock timeouts, serialization or deadlock rollbacks (confirmed non-commit), revoked privileges or non-primary targets, transport drops, and post-dispatch commit uncertainty.
* **Lost commit replies:** Verify durable state over a fresh primary connection using the original scoped idempotency key before retrying or initiating compensating actions.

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

1. **Protect existing history first.** Stop every previous worker and relay that can lead maintenance, prevent restarts and drain transactions. A paused queue can still have an active cleaner. Inventory missing obligations before switching to retention. New settings cannot recover a lost original.
2. **Verify the whole schema.** Compare every candidate's startup policy with the deployed inventory and check the live lease separately. Include maintenance-only kinds. Keep deletion disabled on a mismatch, unknown policy or unexplained gap. Rehearse startup and diagnostics on representative history within the pool's timeouts.
3. **Choose one cleanup owner.** Native expiry needs a common safe lifetime across all kinds, no individual holds and no concurrent revival. Before manual repair, fence all cleaners and wait for their transactions. A cleaner can select a completed job, wait for a retry to commit and then delete the revived job by ID.
4. **Preview under a deadline.** For selective cleanup, approve a job finalization cutoff only after checking [recovery windows](../architecture/messaging.md#when-can-evidence-expire) and investigation holds. If a hold could race deletion, suspend that kind. Supply a valid batch size for both preview and execution. Preview counts all eligible jobs in scope, including busy rows. The batch size limits one execution. Compare eligible volume and time past eligibility with the available database budget. A preview authorizes no writes.
5. **Run bounded work.** Orders and Payments each remove at most one batch strictly before the cutoff. Keep settlement and publication jobs. An empty inquiry target can still trigger a provider lookup. Check durable review state and references for automatic and addressed inquiries alike. Browser uses the primary database clock to prune expired sessions and then expired logout records in separate batches. Preview and deletion counts cover sessions only. Schedule cleanup even when the preview is empty. Keep session privileges with the application.
6. **Stop safely.** Turn off future runs and cancel active callers. A short batch can skip locked rows. Select again on the next run. Count confirmed commits only. After an unknown commit, inspect state before retrying. Stop on schema or privilege errors, unexplained gaps, or pressure on query latency, WAL, replicas or vacuum.

### Read the signals

* **Policy.** Supply the retention values from all current candidate logs to the maintenance view in a read-only transaction. Include an unknown entry for each missing report. Match the current lease to the client separately. A startup report alone only identifies a candidate.
* **Cost.** Track completed history separately from live backlog. Compare retained counts, work still inside its window and eligible rows by queue and kind. The oldest eligible age measures seconds past eligibility. Database and worker clocks can differ. Use the service preview for selective work even when native expiry holds everything.
* **Progress.** Track run mode, duration in seconds, confirmed deletions and last successful execution in UTC. Preview, cancellation and missing observations cannot advance that time. Match each native cleanup outcome to the candidate by database, schema and client ID. These signals depend on River's log format. When upgrading River, verify that a successful nonempty run still reports its deletion count and that a failure still reports an unknown outcome. An error can follow committed batches. Check the remaining history and timeouts before resuming.
* **Gaps.** Start from expected obligations. Check the bound job for Orders. Compare snapshot consumers with the authoritative state and reconcile independent increments against the source when completeness matters. For Payments, confirm from release history that one settlement mode covers every retained fact before supplying it to the diagnostic session. Mixed histories require separate reconciliation by period. The current declaration alone cannot establish past obligations. Invitations alone cannot prove full coverage. Verify original bytes, broker history and subscriber effects separately.

Rollback preserves committed deletions. Before returning to an earlier build, preview the entire accumulated history under its policy and verify its readers. If it could expire required evidence or reject a retained kind, keep it fenced and repair forward.

## Jobs and delivery recovery

For signed deliveries, distinguish [a receipt awaiting a decision](webhook-redrive.md) from [a missing notification](webhook-gaps.md). Start with the verified source and event identity. Stop both recovery paths if local history may have rolled back.

Inspect authoritative state before authorizing any repair—never mutate queue rows manually or auto-replay malformed records:

* **Stalled or exhausted local jobs:** Check maintenance leader liveness, overdue queue age, and retained discarded or cancelled rows directly in the owning database. Separate transient pre-dispatch failures from post-dispatch uncertainty.
* **Payment uncertainty:** Hold dependent business state (such as reserved stock) and query the gateway under the original stable reference before retrying or confirming settlement.
* **Outbox and broker delivery:** Verify retained publication jobs, retained broker stream history (using standard NATS stream inspection tooling), and subscriber inbox receipts independently. Republishing uses original immutable bytes and event identity only after confirming absence within surviving history.
* **Subscriber retries** report processing and broker failures separately. For a serialization rollback, allow redelivery. For a permission denial, restore the intended grants. When a commit reply or broker acknowledgement is lost, check the receipt and durable consumer position before intervening. A failed retry notification can accompany a processing failure, and neither diagnostic proves that another delivery will arrive.
* **Subscriber quarantine and redrive.** Monitor the age of unresolved cases. Check producer obligations and retained stream history when investigating exhausted or missed deliveries. Preserve original coordinates and bytes. Fix the cause, authorize the replay and let the affected subscriber verify its business decision and required work before closing the case. Investigate uncertain results on the primary. Discarding a case cannot prevent a later live delivery.
* **Independent store rollback:** Whenever any database, broker stream, or durable consumer may have rolled back or diverged in time, stop writers and follow [Independent restore](restore.md).

### Ticket reassignment recovery

Deploy export workers compatible with narrower grants before expanding the schema and updating roles. Install compatible readers, switch all assignment writers, then record when full coverage began. Include manual changes in that cutover. Earlier assignments may have no known author. On rollback, keep a compatible writer or close reassignment on both HTTP and RPC. Preserve readers for all retained receipt and history formats.

After a lost reply or `500 outcome_unknown`, replay only the original tenant, employee, key, ticket, recipient and expected revision. Convert the quoted HTTP key to the same canonical lowercase UUID without quotes for RPC. The example has no automatic expiry. Recovery requires current access and lasts while both receipts and facts remain available in the same deployment. Stop automatic writes if retention or continuity is uncertain. After a version conflict, read the ticket and obtain a new decision before changing the precondition.

With authorized access, verify the scoped receipt and original intent on the primary. Match its tenant, ticket and resulting revision to the history entry and verify the actor and transition. A replay returns that earlier decision even if the current assignment has changed. An `op_ref` identifies candidates only. A missing row or denied replay cannot prove rollback. If evidence conflicts, suspend automatic writes and reconcile against the primary. Keep keys, tokens and personal data out of diagnostics.

Restore state, receipts and facts from one consistent database snapshot. Reapply subsequent deletions and reconcile any gaps before reopening writes. Recovery from lost replies and API restarts exercises retained data. It does not establish disaster recovery from backups.

### Ticket export recovery

Moving Tickets from its legacy export table to shared storage requires a maintenance window. Drain and stop the old API and workers, retire the dependent export diagnostics view and take a recoverable backup. Rehearse the transfer against retained data within the migration time and space budgets. The transfer copies files and decisions and converts queue kinds. Keep the service stopped across all migration steps. After interruption, verify the migration ledger and retry the migrator. Once the first schema change commits, use forward recovery or restore the complete pre-cutover database before running old binaries.

Reinstall the updated read-only diagnostics and grants. Verify retained receipts, file availability and pending job links before starting the new workers and reopening admission.

Use the read-only ticket export diagnostics alongside the River leader and backlog views. If the leader is absent or due work is accumulating, restore compatible workers before interpreting pending age. All Tickets workers can lead and run both generation and periodic maintenance. Leader acquisition starts a fresh scan. A missed scan leaves obligations in the database.

An export owns its outcome. A missing or mismatched job, a parked job without a release path, or a terminal job without publication warrants investigation. Let River recover interrupted attempts and let reconciliation close stranded exports. A stopped attempt cannot publish late. Never infer failure from age alone. For an unknown commit, verify the run and its matching job on the primary. A final failure requires a new user request.

Track cleanup delay separately. Expiry ends download access immediately. Maintenance releases expired bytes in batches and preserves the decision and receipt. Treat premature loss as a storage incident. Do not regenerate a file under the old identity.

### Enabling provider notifications

| Profile | Before enabling the endpoint | Processes and access |
| --- | --- | --- |
| Test Stripe | Provision a fresh `paystripe` database with separate credentials. Apply the Stripe migration for the chosen settlement mode. As the migration owner, record the single approved test account in `app.stripe_profile`. Keep the account fixed for the life of the database. | Keep payment commands on loopback. Expose only `POST /webhooks/stripe` on the dedicated HTTPS listener. Use distinct restricted test keys for execution and read-only inquiry. Run the executor, reconciliation worker, notification worker and, in event mode, the relay. |
| Invitations with Resend | Enable [single-recipient tracking](resend-delivery.md) on top of local mail. Configure one stable source identifying Resend, account, environment and subscription. Use the same source and versioned recipient comparison keys for intake and sending. | Mount `POST /webhooks/resend` beside the protected API. Give the API the Svix verification keys. Give the mail worker a sending key. It processes acceptance and delivery receipts without provider read access. |

Use the [reader-first release order](release.md#enabling-signed-deliveries). Never share demo and Stripe logins. A missing test account or a mismatch stops execution. In the Stripe test profile, the local token selects a single test method. Require a separate approval and a new design before accepting real payment credentials.

Rotate endpoint signing keys independently of recipient comparison keys. Add each new comparison key under a fresh version on all participating processes before retiring an older one. Retain the versions needed to compare outstanding deliveries and late replays. A delivery to one recipient's server proves neither a read nor delivery of a later resend.

### Mail acceptance and duplicate risk

Configure mail providers with a lowercase DNS name or a canonical destination IP. Supply the SMTP host and port separately. For Resend, use an HTTPS base URL without credentials, query or fragment. When startup reports a provider and field, check that setting at its source and keep its value out of logs.

Mail concurrency applies per worker process. Account for all replicas when sizing database pools and planning provider capacity. Enforce shared sending quotas separately because a concurrency limit cannot bound requests per second.

`sent` records acceptance by the provider or SMTP relay. Only independent delivery evidence can establish what reached the recipient. The provider can accept mail before the worker receives the reply or commits its receipt. A pending, failed or cancelled row can therefore coexist with an accepted message. The attempt counter measures locally recorded outcomes, including preparation failures, and can miss a crash after submission.

Choose the transport according to the product's tolerance for duplicates.

* **Resend HTTP** uses the delivery ID as the idempotency key. [Resend documents a 24-hour window](https://resend.com/docs/dashboard/emails/idempotency-keys) for returning the original acceptance on an identical request. Keep the same account, sender settings, recipient, template version, inputs and rendered content across retries and rollouts. Preparation runs again. An in-flight request for the same key or an explicit temporary rate limit with a positive `Retry-After` keeps delivery pending without spending a failure attempt. Repeated short waits back off. If the requested wait outlasts the delivery window, the worker wakes to expire the delivery. Changed parameters under the same key cause a terminal conflict. Unconfirmed submissions still consume attempts. After the window, the same key can send another message. Keep the entire retry horizon within that window if relying on deduplication.
* **SMTP** derives Message-ID from the delivery ID and sender domain for correlation. If the relay accepts the message and its final reply is lost, a retry can submit a second copy with the same Message-ID. [SMTP acceptance](https://www.rfc-editor.org/rfc/rfc5321.html#section-6.1) provides no general deduplication guarantee.

Check provider limit counts and requested delays against pending mail deadlines. Sustained throttling can put delivery at risk even when the queue reports no failed attempts. Unknown limits and throttling without a usable delay consume failure attempts.

For a known quota reset, River schedules the next attempt after both the reset and any longer provider delay, with a small spread to avoid simultaneous retries. Resend uses [UTC calendar windows](https://resend.com/docs/api-reference/usage/retrieve-usage). A successful deferral preserves the job's failure budget. If the delivery window closes first, the worker wakes to expire the delivery. Database failures still count as failures.

The quota alert reports recent provider refusals. It can clear while deliveries are still blocked. Compare the read-only mail backlog with the River jobs view using the matched job ID. Check pending deliveries with no runnable job or with a next attempt at or after the delivery deadline. Escalate mandatory notices at risk to their owner immediately.

River owns the retry schedule. A forced retry or recovery after a crash before River records the delay can cause an earlier provider call. The worker rechecks expiry and source eligibility. Before an authorized early retry, confirm that the provider can accept mail, any explicit delay has elapsed and the original job is still pending execution. Never edit queue rows or create a replacement delivery to bypass a refusal.

For [invitation resends](release.md#invitation-resends), the command receipt and original `202` confirm acceptance into the queue. `Location` identifies the invitation. Loss of the creator's membership alone leaves accepted mail eligible. Revoking the invitation before preparation cancels the delivery without a provider call on that attempt.

Use the read-only mail backlog to correlate pending and failed deliveries with queue state. Include expired mandatory notices for the product's source kinds. The view omits `cancelled` deliveries with reason `revoked`. River can show `completed` for these. With authorized read access, check the delivery record by delivery ID for status, reason, deadline and completion time. Escalate missing access or evidence to the data owner. An empty queue cannot establish whether the provider accepted a message.

To pause all mail, stop all relevant workers and disable restarts. This also pauses initial emails. Already prepared calls can still proceed. Account for active attempts, preserve queued work and deadlines, then resume with compatible workers.

For an uncertain result, keep addresses, message bodies, raw job data and provider replies out of incident reports.

1. Reconcile the original submission and any stored provider receipt against provider or relay records. Leave eligible retries to the existing job within its attempt limit, including any provider retry delay. A missing or discarded job requires investigation.
2. Stop further sends when permission is revoked or `send_by` expires. Each preparation checks current eligibility. A revocation after that check or a deadline after dispatch cannot recall an in-flight message. Escalate an unmet mandatory notice to its owner.
3. If acceptance is uncertain, parameters changed or the deduplication window may have elapsed, escalate before authorizing any additional send. Preserve the original evidence. Never rotate the key, switch transports or extend the deadline to bypass a refusal.

### Payments settlement mode

The release owner chooses `local` for standalone settlement or `events` when settlement must also enqueue publication. Older databases have no declaration. Tables, grants and past jobs cannot establish the intended obligation. Confirm it with the owner before running the selected migrator, even for an empty database.

1. Pause intake. Reconcile open payments against provider evidence, outstanding publications against broker acknowledgements and dependent reservations against their decisions. Drain workers and relays and disable restarts of old binaries. Earlier builds can claim work without checking the mode. Verify the backlog again after shutdown.
2. For a first installation or upgrade, run the chosen profile. Its initial declaration becomes part of the migration history. Reusing the opposite profile fails the history check. To switch later, retain the original migration files and checksums in every subsequent release. Append a migration that checks the previous mode and changes it under release authority. Update the expected mode in the postconditions. Postpone the switch while any outstanding obligation or retained job needs a reader the new profile lacks.
3. Rerun the release migrator, verify one matching declaration and read-only worker access, then start compatible workers and the relay for `events`. Check reconciliation and trace a payment through its fact and any required publication and reservation decision before reopening intake.

In both the ordinary and test-provider databases, event settlement commits one fact, its original publication job and a permanent binding to that job and envelope. The application cannot access the binding. Workers can read and insert facts and bindings but cannot update or delete either. The relay uses the same worker role. Its checks detect a missing or inconsistent history, including a different job with identical bytes. They cannot establish independence from a writer able to create both histories.

Before changing the publication evidence in an event database, pause relay delivery and fence all writers, including inquiries and webhook workers. Install and verify the binding schema first. Keep delivery stopped for unbound obligations. Under exclusive repair authority, compare each original job and its original bytes with the immutable fact, approved destination, provider evidence and surviving downstream receipts. Use database precision when recording payment times. Compare the digest of the complete original Protobuf event and check its stream separately. Preserve the original bytes. Record a binding only when the original and the unique job identity are proven. Escalate gaps to Payments. A digest calculated from the surviving queue alone cannot establish provenance.

Check active jobs for missing bindings before restarting. The relay refuses startup with such a gap and rechecks the individual fact, contract, job and digest before sending. Treat missing evidence or a mismatch as a held publication. Investigate before redrive and keep the original bytes. A temporary read failure can be retried within the job budget. Check broker and consumer history separately after a lost acknowledgement.

Rollback requires a build that enforces the declared mode and understands every retained obligation. After the first bound publication, keep writers that omit bindings fenced. If no compatible release is available, keep processing stopped and repair forward. Never reconnect an unchecked binary or edit the migration ledger to force a profile change.

### Upgrading payment polling

Use the ordinary worker for new installations. To roll from a dispatch-only polling deadline, keep the declared settlement mode and use its intermediate worker release. The bridge reads independent deadlines but gives newly confirmed processing payments the dispatch deadline. It shares the queue, configuration, privileges and publication obligations of the ordinary worker.

1. Follow the [schema release procedure](release.md#schema-and-database-releases) before replacing any worker. For databases that still need the polling column, the original migration holds an exclusive table lock while it fills existing processing deadlines. Both Payments migrators limit lock waits, but reads and writes can still time out during that update. Measure the impact with representative data and concurrent traffic. If it exceeds the service budget, schedule a maintenance window. Otherwise run the matching migrator with the old workers in place. Refresh diagnostic grants and the view after successful verification.
2. Roll from the old release to the bridge. Start replacement capacity before draining each outgoing instance. Verify actual queue progress, preserved deadlines, reservation holds and any required publications. Old workers can still write processing rows without a polling deadline during this step. Compatible readers use the dispatch deadline for those rows.
3. Before starting any independent-deadline writer, verify that all dispatch-only settlement and reconciliation workers have exited, including in-flight calls. Prevent old revisions from restarting through autoscaling, rollback or scheduled runs. A healthy bridge replica alone cannot prove this.
4. Roll from the bridge to the ordinary worker with the same overlap and drain procedure. During this step the first worker to persist processing determines the polling window. Both releases preserve it across retries and recovery.

Once an independent deadline has been written, roll back only as far as the bridge. If old and independent writers already overlap, fence the dispatch-only versions first and inspect affected payments against provider evidence. Never extend a saved deadline or repeat a charge to repair an interrupted rollout.

### Overdue payments

Investigate pending payments without an active settlement job separately. The saga view reports their age from acceptance. Missing or terminal work alone cannot prove that a sender ran or that a replacement is safe. Inspect the original command, job history and provider evidence before recovery.

A dispute about a payment blocks dispatch, polling decisions and targeted reconciliation on that payment. An ordinary review marker alone still permits targeted reconciliation. Inspect the dispute alongside the original fact. A dispute about the contents of a webhook stops that receipt only. Independent inquiry may still establish the payment outcome.

Confirmed processing keeps the reservation held. The transition clears the payment token because only status inquiries are allowed from this point. For older processing rows, verify that all remaining readers and rollback targets support token-free polling, then clear historical tokens in bounded batches. Revisit locked rows and verify completion independently. This cleanup leaves earlier backups and database logs subject to their own retention rules.

The settlement worker defers its next status inquiry without spending a retry attempt. A provider adapter can specify a positive delay with each processing response. Otherwise the worker uses the service default. Choose a delay that fits provider limits and the number of payments in flight.

The dispatch deadline limits authorization to send a charge. The first confirmed processing response opens a separate 15-minute polling window, even if the response arrives after that deadline. Later responses and restarts preserve the original window. The worker caps each delay at the time remaining. An inquiry already in flight can still establish a terminal result. A completed job alone does not establish settlement.

Payments owns manual review. The read-only saga view measures overdue time from the polling deadline when present and from the dispatch deadline for uncertain payments or cases that entered review without a polling window. An overdue payment without a live settlement job gets one automatic status inquiry, even if queue history is missing. A scan takes one unlocked payment at a time. Size the scan cadence against the product backlog and provider limits.

The worker marks the payment for review before contacting the provider. If the inquiry is interrupted or inconclusive, keep the reservation held. After provider recovery, an authorized Payments operator can enqueue a reconciliation job through River with the original payment ID. This job only requests status. Verify the terminal fact, any required publication and the dependent reservation decision separately. Escalate missing or conflicting evidence to the provider.

A status inquiry can complete while the provider is still processing the payment. The payment stays under review and the reservation stays held. Use the payment record to track unresolved cases even after completed inquiry jobs have been pruned.

Only the execution worker may resume an uncertain dispatch. The provider must confirm that the previous attempt was never accepted and cannot take effect later, including a paused sender that has yet to reach the network. Its adapter must distinguish this guarantee from an empty lookup and explicitly bind permission to the original payment and a valid deduplication window. Reuse the original terms and recheck both deadlines after locking the payment. Once processing is confirmed, use inquiries only and require the same provider and charge reference. A late processing response for another charge opens a dispute even after a terminal decision. Only a payment with no prior authorization can be declined locally for expiry or a missing token. To redeliver a notification, recover the original publication with its event identity.

The schedule starts on leader acquisition. Keep compatible readers for every leader role once new jobs or review markers exist.

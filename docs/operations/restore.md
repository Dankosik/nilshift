# Recover independent histories

[Operations overview](README.md) · [Messaging architecture](../architecture/messaging.md) · [Release handoff](release.md)

When databases, JetStream or durable consumers may have rolled back or diverged, the incident lead coordinates cutover. Histories cannot converge automatically. Service owners verify durable state including provider effects. Keep affected traffic closed through unexplained gaps, unknown effects and surviving events without verified decisions.

## Pause new exports during a rollout

During a [rollout](release.md#rollout-rollback-and-forward-repair), route to an API refusing new exports. Drain accepting instances and account for in-flight transactions. Preserve authorized replay, status, downloads, compatible workers and cleanup. Test known-key recovery and fresh-key refusal without obligations.

Verify every potential leader handles retained kinds including completed jobs and runs reconciliation. Check backlog before reopening with a new request. This pause lets accepted work finish. Restore requires full fencing.

## Fence before restoring

1. **Freeze writers and dispatch.** Record start time, affected owners and last verified outcomes. Stop API writes, claims, cleanup, redrives, pulls and external sends. Disable restarts, revoke stale credentials and terminate sessions to prevent delayed commits.
2. **Preserve evidence.** Retain surviving records, operator journals and encrypted backups. Record database backup times and timelines, stream names and generations and consumer progress. Assign fresh generations to recreated or divergent streams to distinguish old sequences and advisories.
3. **Restore in isolation.** Preserve surviving histories. Restore each affected database in full (business state, receipts, jobs, inbox, quarantine and migration history) with fresh credentials. Verify migrations, grants, readers and post-backup erasures before runtime access.
4. **Check broker and consumers.** Keep surviving streams and cursors for comparison. Match replacement streams and durable consumers to approved retention, replication, deduplication and acknowledgement settings. Rebuild disposable caches. Verify positions against restored inboxes.

## Compare evidence and reconcile

Exchange restricted, sanitized owner exports. Keep payloads and credentials out of logs. Check [rollback boundaries](release.md#rollout-rollback-and-forward-repair) against surviving and later history. An older backup cannot rule out a later decision or external effect.

| Divergence | Recovery rule |
| --- | --- |
| Event survives producer decision | Restore intent, scoped receipt, reply, decision and publication obligation from verified later history. Delivered mail cannot prove intent. Fence writes while old keys could create new commands. |
| Broker lacks confirmed producer obligation | Verify absence for that generation and check each subscriber. Republish only proven gaps with original ID, destination, subject, immutable attributes and bytes. Check the producer's bound job ID and payload digest. Identical bytes cannot replace bound jobs. |
| Subscriber behind cursor | Inspect from a verified earlier boundary. Account for surviving effects elsewhere before replay through the same logical consumer. |
| Cursor behind subscriber | Re-consume through the same logical subscriber. Check receipts and effects including ignored older snapshots. Rebuild missing views from authoritative state if receipts suppress required writes. |
| Source expired before capture | Record exact unverified range, owner and evidence. Require producer proof or explicit owner disposition for closure. |
| Provider acknowledgement lost | Provider owner inquires by saved reference. Fence dispatch and maintain dependent holds such as reservations until recording a verified terminal outcome. |

Before starting payment workers verify the restored [settlement mode](README.md#payments-settlement-mode) against the release decision. Reconciliation can query status and record verified results with publications. Only execution workers can [resume an eligible attempt](README.md#overdue-payments). If the fact and publication survived, trace the event through the downstream reservation consumer's inbox and verify the reservation decision.

### When attachment confirmation rolls back

Restore can make a confirmed file appear expired, risking permanent deletion. Matching bytes cannot prove confirmation.

1. Isolate bucket and database. Stop API writers, workers and old deployments. Revoke access, terminate sessions, account for in-flight work and fence queues.
2. Record uncertain interval, protected scope and owner. Preserve even objects without rows. Reconstruct decisions and receipts from consistent later backups, database archives or verified journals.
3. Verify confirmed keys against recorded length and SHA-256. Compare authorized inventory against the database. Restore missing or corrupt bytes in isolation from independent backups. Live buckets retain no recoverable previous version after deletion.
4. Keep unresolved scopes closed. Verify original replies and authorized downloads. Review [cleanup candidates](../architecture/attachments.md#rollout-and-rollback) against reconciled history before restoring deletion rights. Restart only approved processes with fresh credentials.

### A signed delivery survives on only one side

Stop replay and status reconciliation. Compare provider history, receipts, outstanding jobs, conflicts and facts with the last trusted timeline. Fresh signatures prove only the latest attempt.

If a downstream reservation consumer acted, recover the original payment binding, fact, reply and publication identity and bytes from verified history. Compare the surviving receipt and reservation before resuming. Never reconstruct from current status. Assign owners, record gaps and fence dispatch and publication wherever evidence is missing.

### Example when only a mail consumer rolls back

Suppose a split mail consumer rolls back before recording an event after provider acceptance. The upstream producer and JetStream retain the event while the mail database loses both inbox receipt and delivery record. Replaying the original bytes can allocate a fresh delivery ID and send again under a new provider key.

1. Stop pulls, redrive and sends. Match the event and source record to the original delivery ID via a later backup or verified journal. Check [replay and retention limits](../architecture/messaging.md#when-can-evidence-expire) on the original timeline.
2. After verifying acceptance, recover the inbox receipt and completed delivery together. Verify no pending job can repeat that delivery. Reconcile deliberate resends separately. Resume only proven outstanding work still eligible under the original identity.
3. For missing references, unavailable evidence or ambiguity assign an unresolved case and fence work for manual reconciliation. Expired keys and empty lookups cannot prove failure.

Local mail carries the same risk. Match creation and each legitimate resend to separate receipts, deliveries and provider evidence. A backup taken before a worker claimed a job can show an untouched queue even after relay acceptance. Verify later history across all transports before dispatch. Never resend to resolve uncertainty.

## Reapply erasures and revocations

Before irreversible transitions assign erasure and revocation history ownership. Verify coverage from each supported backup through cutover independently of restored data. Include retained deliveries, quarantine, broker snapshots, database logs, exports and backups. Reapply decisions before access or dispatch. The incident lead isolates affected paths until owners reconcile incomplete evidence.

## Verify and reopen

1. Reconcile gaps, open quarantine, retry budgets and uncertain external operations again.
2. Record repairs, confirmed and potential loss, recovery time and owner sign-off on remaining uncertainty.
3. Replay an old key and event on fresh connections, then submit new authorized intent. Verify original reply, durable publication and one effect per required subscriber. Compare send attempts and acceptances separately under [original transport guarantees](README.md#mail-acceptance-and-duplicate-risk).
4. Ramp within spare capacity and backlog-age limits. Immediately fence and preserve evidence on mismatch.

## Qualify recovery before relying on it

Backups alone cannot prove RPO or RTO. Before claiming production targets rehearse isolated off-host restores, cross-domain broker leader loss, lost final-delivery advisories, divergent stream generations and interrupted provider calls. Repeat after topology, storage or provider changes.

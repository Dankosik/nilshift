# Recover independent histories

[Operations overview](README.md) · [Messaging architecture](../architecture/messaging.md) · [Release handoff](release.md)

Use this procedure when databases, streams or durable consumers may have diverged or rolled back independently. Databases, JetStream and providers cannot converge automatically. The incident lead coordinates cutover. Service owners verify durable state. Keep affected traffic closed for any surviving event without a verified decision, unknown external effect or unexplained gap.

## Pause new exports during a rollout

Apply additive migrations first. Before opening admission, verify that every worker eligible for leadership understands all retained job kinds, including completed work, and runs reconciliation. Keep a compatible reader and worker available if an older build cannot start. Fix forward without deleting history.

Route to a compatible API refusing new exports. Drain old instances and account for in-flight transactions before declaring admission paused. Keep authorized replay, status, downloads, workers and cleanup running. Verify a known key resolves to the same export and a fresh key creates no obligation. Check backlog and reconciliation before reopening with an explicit new request.

This pause allows writes for accepted work. A database restore requires the full fence below.

## Fence before restoring

1. **Freeze writers and dispatch.** Record start time, affected owners and last verified outcomes. Stop API writes, claims, cleanup, redrives, pulls and external sends. Disable restarts, revoke stale credentials and terminate sessions to prevent delayed commits.
2. **Preserve evidence.** Retain surviving records, operator journals and encrypted backups. Record database backup times and timelines, stream names and generations and consumer progress. Assign fresh generations to recreated or divergent streams to distinguish old sequences and advisories.
3. **Restore in isolation.** Preserve surviving histories. Restore each affected database in full (business state, receipts, jobs, inbox, quarantine and migration history) with fresh credentials. Verify migrations, grants, readers and post-backup erasures before runtime access.
4. **Check broker and consumers.** Keep surviving streams and cursors for comparison. Match replacement streams and durable consumers to approved retention, replication, deduplication and acknowledgement settings. Rebuild disposable caches. Verify positions against restored inboxes.

## Compare evidence and reconcile

Exchange restricted, sanitized owner exports. Keep payloads and credentials out of logs. Resolve each divergence conservatively.

| Divergence | Recovery rule |
| --- | --- |
| Event survives producer decision | Restore intent, scoped receipt, reply, decision and publication obligation from verified later history. Delivered mail cannot prove intent. Fence writes while old keys could create new commands. |
| Broker lacks confirmed producer obligation | Verify absence for that generation and check each subscriber. Republish only proven gaps with original ID, destination, subject, immutable attributes and bytes. Check Orders job ID and digest. Identical bytes cannot replace bound jobs. |
| Subscriber behind cursor | Inspect from a verified earlier boundary. Account for surviving effects elsewhere before replay through the same logical consumer. |
| Cursor behind subscriber | Re-consume through the same logical subscriber. Check receipts and effects including ignored older snapshots. Rebuild missing views from authoritative state if receipts suppress required writes. |
| Source expired before capture | Record exact unverified range, owner and evidence. Require producer proof or explicit owner disposition for closure. |
| Provider acknowledgement lost | Provider owner inquires by saved reference. Fence dispatch and maintain dependent holds such as reservations until recording a verified terminal outcome. |

Before starting Payments workers verify restored [settlement mode](README.md#payments-settlement-mode) against the release decision. Reconciliation can query status and record verified results with publications. Only execution workers can [resume an eligible attempt](README.md#overdue-payments). If fact and publication survived, trace the event through Inventory's inbox and verify the reservation decision.

### When attachment confirmation rolls back

Restore can make a confirmed file appear expired, risking permanent deletion. Matching bytes cannot prove confirmation.

1. Isolate bucket and database. Stop API writers, workers and old deployments. Revoke access, terminate sessions, account for in-flight work and fence queues.
2. Record uncertain interval, protected scope and owner. Preserve even objects without rows. Reconstruct decisions and receipts from consistent later backups, database archives or verified journals.
3. Verify confirmed keys against recorded length and SHA-256. Compare authorized inventory against the database. Restore missing or corrupt bytes in isolation from independent backups. Live buckets retain no recoverable previous version after deletion.
4. Keep unresolved scopes closed. Verify original replies and authorized downloads. Review [cleanup candidates](../architecture/attachments.md#rollout-and-rollback) against reconciled history before restoring deletion rights. Restart only approved processes with fresh credentials.

### A signed delivery survives on only one side

Stop replay and status reconciliation for the affected interval. Compare provider history, receipts, outstanding jobs, conflicts and facts with the last trusted timeline. Fresh signatures prove only the latest attempt. Earlier decisions may be missing.

If Inventory acted on a lost event, recover original payment binding, fact, saved response and publication identity and bytes from verified history. Compare surviving receipt and reservation before resuming. Never recreate occurrences from current status. Assign an owner, record unresolved intervals and stop dispatch and publication wherever evidence is missing.

### Example when only Mail rolls back

Suppose Mail rolls back before consuming an event after provider acceptance. Invitations and JetStream retain it. Mail loses receipt and delivery. Replaying original bytes can allocate a fresh delivery ID and send again under a new provider key.

1. Stop pulls, redrive and sends. Match event and invitation to original delivery ID via later backup or verified journal. Check [replay and retention limits](../architecture/messaging.md#when-can-evidence-expire) on the original timeline.
2. After verified acceptance recover inbox receipt and completed delivery together. Exclude pending resends. Resume only proven outstanding work still eligible under the original identity.
3. For missing references, unavailable evidence or ambiguity assign an unresolved case and fence work for manual reconciliation. Expired keys and empty lookups cannot prove failure.

Local mail carries the same risk. Match creation and each legitimate resend to separate receipts, deliveries and provider evidence. Never resend to resolve uncertainty.

## Reapply erasures and revocations

Before irreversible transitions assign erasure and revocation history ownership. Verify coverage from each supported backup through cutover independently of restored data. Include retained deliveries, quarantine, broker snapshots, database logs, exports and backups. Reapply decisions before access or dispatch. The incident lead isolates affected paths until owners reconcile incomplete evidence.

## Verify and reopen

1. Re-run reconciliation across all unresolved gaps, open quarantine cases, retry budgets, and uncertain external operations.
2. Document repaired counts, confirmed versus potential loss, elapsed recovery time, and explicit owner sign-off for any remaining uncertainty.
3. On fresh connections, replay a prior key and event, then submit a new authorized intent. Verify the original reply, durable publication and one logical effect per required subscriber. Compare send attempts and provider acceptances separately under the [original transport guarantees](README.md#mail-acceptance-and-duplicate-risk).
4. Ramp traffic gradually within spare capacity and backlog-age bounds; immediately re-fence admission and preserve evidence on any mismatch.

## Qualify recovery before relying on it

Backups alone cannot prove RPO or RTO. Before claiming production targets rehearse isolated off-host restores, cross-domain broker leader loss, lost final-delivery advisories, divergent stream generations and interrupted provider calls. Repeat after topology, storage or provider changes.

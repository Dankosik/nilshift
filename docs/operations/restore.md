# Recover independent histories

[Operations overview](README.md) · [Messaging architecture](../architecture/messaging.md) · [Release handoff](release.md)

Use this recovery model whenever a database, broker stream, or durable consumer may have rolled back or diverged relative to another service's history. Independently backed-up databases, JetStream streams, and external providers do not converge automatically—an incident lead coordinates cutover while each service owner verifies its own durable state. Keep affected traffic closed while any surviving event lacks a verified decision, an external side effect remains unknown, or a history gap is unexplained.

## Pause new exports during a rollout

Apply additive migrations first. Before opening admission, verify that every worker eligible for leadership understands all retained job kinds, including completed work, and runs reconciliation. Keep a compatible reader and worker available if an older build cannot start. Fix forward without deleting history.

To pause admission, route requests to a compatible API that refuses new exports. Drain all previously accepting instances and account for their in-flight transactions before declaring the pause effective. Keep authorized receipt replay, status reads, downloads, workers and cleanup running. Confirm that a known key still resolves to the same export and a fresh key leaves no obligation. Reopen with an explicit new request after checking backlog and reconciliation.

This pause allows writes for accepted work. A database restore requires the full fence below.

## Fence before restoring

1. **Freeze writers and dispatch.** Record incident start time, affected owners and last verified outcomes. Stop API writes, worker claims, cleanup, redrives, consumer pulls and external sends. Disable automatic restarts, revoke stale credentials and terminate active sessions so delayed transactions cannot commit.
2. **Preserve evidence and timelines:** Retain surviving records, operator journals, and encrypted backups. Record database backup timestamps and timelines, broker stream names and generations, and consumer progress. Assign a new stream generation to every recreated or divergent stream so old sequences and advisories are never confused with new ones.
3. **Restore affected stores in isolation.** Preserve surviving histories. Restore each affected service's full database (business state, idempotency receipts, jobs, inbox receipts, quarantine, and migration history) into isolated targets with fresh credentials. Verify applied migrations, role grants, compatible readers and any erasures since the backup before granting runtime access.
4. **Check broker and consumers.** Keep surviving streams and cursors intact for comparison. Where replacement is necessary, provision streams and durable consumers matching the approved retention, replication, deduplication, and acknowledgement profile. Rebuild disposable caches from scratch and verify consumer positions against restored inbox state.

## Compare evidence and reconcile

Exchange restricted, sanitized owner exports (keeping raw payloads and credentials out of logs) and resolve each divergence class conservatively:

| Divergence | Recovery rule |
| --- | --- |
| Downstream event survives a lost producer decision | Restore the original intent, scoped receipt, saved reply, business decision and publication obligation from a verified later history. A delivered email cannot establish the caller's intent. Keep writes fenced if the old key could become a new command. |
| Confirmed producer obligation missing from broker | Verify absence for the affected generation and check each subscriber. Republish only proven gaps with the original ID, destination, subject, immutable attributes and bytes. For Orders check the bound job ID and digest. A new job with identical bytes cannot replace that binding. |
| Subscriber behind an advanced broker cursor | Inspect from a verified earlier boundary. Account for effects that survived elsewhere before replaying missing work through the same logical consumer. |
| Broker cursor behind subscriber state | Re-consume through the same logical subscriber. Check receipts and effects. A receipt can record a decision to ignore an older snapshot. Rebuild a missing view from authoritative state if the surviving receipts would suppress required writes. |
| Source history expired before capture | Record the exact unverified sequence range, owner, and evidence; close only on surviving proof from the producer or explicit owner disposition. |
| External provider acknowledgement lost | Provider owner inquires under the saved provider reference while dispatch stays fenced and dependent holds (such as stock reservations) remain intact until a verified terminal outcome is recorded. |

For Payments, verify the restored [settlement mode](README.md#payments-settlement-mode) against the release decision before starting any worker. Reconciliation can query status and record a proven result with its required publication. It cannot initiate a charge. Only the execution worker can [resume an eligible attempt](README.md#overdue-payments). If the fact and publication survived, trace the original event through the Inventory inbox and verify the corresponding reservation decision.

### When attachment confirmation rolls back

A restored database can show a verified upload past its deadline even though the customer already received confirmation. The stored version can still match every byte and checksum. Running expiry against that snapshot could turn an accepted file into a deletion candidate.

1. Isolate the affected bucket and database. Stop API writers, all worker replicas and old deployments. Revoke their access, terminate sessions and account for in-flight object operations before opening the restored database. Keep queued work fenced. A reporting worker can still expire uploads.
2. Record the uncertain interval, protected scope and person responsible for resolving it. Preserve all versions, including keys without a row. Reconstruct decisions and receipts from a later consistent backup, archived database history or a verified decision journal. Never infer confirmation from matching bytes or ask a client to confirm again.
3. Check both directions. Read every confirmed version by its recorded identity and verify length and digest. Compare the full object inventory against the database, including noncurrent versions and missing rows. A listing cannot reveal a completely missing key. If restoring bytes assigned a new version, verify the full contents against authoritative evidence before a controlled, recorded change of binding while writers remain isolated.
4. Keep each unresolved scope closed until its history is complete or the owner explicitly resolves each gap. Verify original confirmation replies and authorized downloads through compatible readers. Review [cleanup candidates](../architecture/attachments.md#rollout-and-rollback) against the reconciled history before restoring deletion privileges. Recheck old queued work and restart only approved processes with fresh credentials.

### A signed delivery survives on only one side

Stop ordinary replay and status reconciliation across the affected interval. Compare provider history, receipts, outstanding jobs, conflicts and local facts against the last trustworthy timeline. A fresh signature proves the new delivery attempt only. It cannot establish that the restored database contains all earlier decisions.

If Inventory already acted on a lost payment event, recover the original payment binding, fact, saved response and publication with the original identity and bytes from verified history. Compare them with the surviving consumer receipt and reservation before resuming. Never publish a replacement occurrence derived from the current payment status. Record an owner and the unresolved interval and keep dispatch and publication stopped wherever evidence is missing.

### Example when only Mail rolls back

Suppose the provider accepted an invitation email and Mail is restored to just before it consumed the event. Invitations and JetStream still have the event. The restored database has neither the inbox receipt nor the delivery. Replaying even the original bytes can allocate a fresh delivery ID and send a second email under a different provider key.

1. Keep pulls, redrive and sends stopped. Match the retained event and invitation to the original delivery ID using a later backup or verified journal. Check the [replay and retention limits](../architecture/messaging.md#when-can-evidence-expire) against the original timeline.
2. With verified acceptance, recover the inbox receipt and completed delivery together and verify that no pending job can resend it. Resume only work proven outstanding and still eligible under the original identity.
3. If the reference is missing, provider evidence is unavailable or the result is ambiguous, record an unresolved case with its owner. Keep affected work fenced for manual reconciliation. An expired key or empty lookup cannot establish that the original send failed.

The same risk applies to local mail after a database restore. One invitation can have multiple legitimate deliveries. Match the creation and each requested resend to its own receipt, delivery and provider evidence. Never request another send to resolve uncertainty about an earlier one.

## Reapply erasures and revocations

Before any irreversible transition, name the owner of the erasure and revocation history. Verify coverage from each supported backup through cutover using evidence independent of the restored database. Reapply decisions before granting access or resuming dispatch. Include retained deliveries, quarantine, broker snapshots, database logs, exports and backups in the scope. When evidence is incomplete, the incident lead must keep the affected paths isolated until the owner reconciles them.

## Verify and reopen

1. Re-run reconciliation across all unresolved gaps, open quarantine cases, retry budgets, and uncertain external operations.
2. Document repaired counts, confirmed versus potential loss, elapsed recovery time, and explicit owner sign-off for any remaining uncertainty.
3. On fresh connections, replay a prior key and event, then submit a new authorized intent. Verify the original reply, durable publication and one logical effect per required subscriber. Compare send attempts and provider acceptances separately under the [original transport guarantees](README.md#mail-acceptance-and-duplicate-risk).
4. Ramp traffic gradually within spare capacity and backlog-age bounds; immediately re-fence admission and preserve evidence on any mismatch.

## Qualify recovery before relying on it

Backups alone prove neither RPO nor RTO. Rehearse isolated off-host restores, broker leader loss across failure domains, lost final-delivery advisories, divergent stream generations, and interrupted external provider calls before claiming production recovery targets—and re-qualify after topology, storage, or provider changes.

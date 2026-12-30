# Recover accepted webhook deliveries

Require intact history. Stop writers, workers and imports for [independent restore](restore.md). Reconcile missing receipts with the product. Never fabricate notices or weaken signature freshness.

## Find the obligation

Install views under a separate read-only diagnostic role. Compare backlog with signed intake volume, latency, receipt outcomes (incompatibility, duplicates, conflicts, uncertain commits) and River failures even when workers appear healthy.

```sql
SELECT state, job_state, reason, count(*), max(age) AS oldest
FROM diagnostics.webhook_receipts
WHERE state <> 'completed'
GROUP BY state, job_state, reason;

SELECT * FROM diagnostics.webhook_conflicts WHERE resolved_at IS NULL;
```

Find the internal ID in receipt, conflict and action views. Correlate job ID and reference with product diagnostics. Missing jobs leave obligations open. Completed receipts can have unresolved conflicts. Escalate missing bindings and separate business disputes to the payment or send owner.

For changed bytes compare provider evidence. Stripe ignores creation-time changes alone when source, event ID, type, projection version and intent match. Resend requires matching delivery time, email and delivery IDs and recipient evidence. Preserve original receipts on duplicates.

Restore provider access before retrying unavailable reads. Deploy readers for unsupported projections. Require authoritative evidence for uncertain status. Silence proves no outcome.

## Authority

After additive migration the administrator provisions a database-named `_operator` login with local webhook grants. Enroll in `app.webhook_operators` only for authorized accounts, environments and product scopes covering every source object.

Only the trusted runner may hold this login. Its SQL grants permit queue changes. Never distribute it to humans, APIs or workers. Enforce source and action limits, bounded pools and deadlines, verified TLS, SCRAM, owner authentication and protected reviewer, object, source and disposition evidence. No provider credentials or product facts required.

Stop old runners, deploy compatible workers and reapply grants to revoke legacy permissions. Check inherited rights. Pause rollback maintenance until runner and grants agree.

## Decide and verify

The returned decision and job ID come from the original audit entry. The same review returns that ID even after replacement or job deletion. Zero means the audit has no job reference. Closure and unresolved conflicts can still refer to the prior job.

Supply the trusted source and UUIDs for the receipt, protected evidence and any conflict. Use a fresh operation UUID per review. After a lost or uncertain reply, replay the exact request and UUID under the same authorized database login. If it changed, reconcile first. Exclude provider payloads, recipient data, secrets and free text from requests and telemetry.

* **Retry.** Await active work. Repair failure first. Revive exhausted or cancelled pending work or link one replacement for missing jobs. Repeating POST cannot restart them.
* **Resume.** Release a reviewed block only after resolving each conflict separately. Preserve the signed projection. If the prior job completed, follow the replacement job in the audit record. A late report from the prior worker must stay with the original job. The replacement gets the remaining attempts or one attempt if exhausted.
* **Close.** Document justification for retiring work or resolving a late conflict. Preserve final facts. Compensate separately.

Lock receipt and check authority, conflicts and job state. Audit and queue changes commit together. Audit proves only operator action. Workers verify bindings, provider evidence and facts. New disputes or holds can surface then. Closure skips verification without clearing disputes or holds. Maintain restrictions until receipt, job, fact and required publication are independently verified.

## Retention and rollback

Verify durable decisions before pruning completed jobs. Retain open obligations and cases, cancelled and exhausted work, operator audit, identity and equivalence evidence, historical comparison keys, bindings, facts and publication identities. No automatic expiry is approved. Before reducing closed history agree replay, backup, investigation and privacy windows. Prove late duplicates and resolved conflicts remain recognizable. On rollback suspend intake, preserve evidence and retain compatible workers and decoders for every stored version. Reconcile missed deliveries after reopening.

# Recover accepted webhook deliveries

Use this procedure only with intact product history. After an independent restore, stop writers, workers and imports and follow [independent restore](restore.md). A missing delivery with no receipt requires product reconciliation. Never manufacture a notification or relax signature freshness.

## Find the obligation

Install the webhook diagnostic views with a restricted read-only role, separately from application credentials. Watch intake volume and latency on the signed route, receipt outcomes including incompatible projections, duplicates, conflicts and unknown commits, and River attempt failures. Compare these signals with the receipt backlog even when no worker reports errors.

```sql
SELECT state, job_state, reason, count(*), max(age) AS oldest
FROM diagnostics.webhook_receipts
WHERE state <> 'completed'
GROUP BY state, job_state, reason;

SELECT * FROM diagnostics.webhook_conflicts WHERE resolved_at IS NULL;
```

Look up the internal receipt ID in the receipt, conflict and action views. Use its job ID and reference with product diagnostics. A missing job does not release an obligation. A completed receipt can have a separate open conflict. Escalate an absent binding to the owner of the outgoing payment or send. Resolve business disputes with that owner separately.

When the same event arrives with different bytes, compare the evidence for that provider. Stripe treats a changed creation time alone as a duplicate when the source, event identity, type, projection version and payment intent still match. Resend also requires the same delivery time, email and delivery identifiers, and matching recipient evidence. A duplicate leaves the original receipt intact.

Restore provider access before retrying unavailable status reads. For an unsupported projection, deploy a compatible reader first. For an unconfirmed status, obtain authoritative payment or delivery evidence. Never infer success or failure from a missing response.

## Authority

After additive migration, the database administrator provisions a database-named `_operator` login and applies webhook operator grants there. Enroll it in `app.webhook_operators` only for the trusted account, environment and product scope. Enrollment covers all source objects. Omit it unless the owner authorizes that entire scope.

Only the trusted maintenance runner may hold this credential. Its SQL grants permit queue changes. It enforces source and action restrictions. Never share with humans, APIs or workers. Bound pool size and operation deadlines. Require verified TLS, SCRAM, an authenticated owner and protected evidence of reviewer, object, source and authorized disposition. No provider credentials or product fact access required.

When upgrading, stop old maintenance runners, deploy compatible workers and reapply the operator grants to remove legacy product permissions. Check effective privileges including inherited roles. Keep maintenance paused during rollback until runner and grants agree.

## Decide and verify

Use the shared recovery operation with the trusted source, receipt UUID, a fresh operation UUID and the UUID of the protected evidence record. Include the specific conflict UUID when resolving a case. Never put provider payloads, recipient data, secrets or free-form notes in the request or telemetry.

* **Retry** checks a pending receipt after exhaustion, cancellation or loss of the job. A running, scheduled or otherwise active job must settle first. Repair the underlying failure before authorizing more work.
* **Resume** permits return from a reviewed block. The original signed projection remains authoritative. Each conflicting variant needs its own decision. Outstanding conflicts prevent resumption.
* **Close** retires a reviewed obligation without further processing, or resolves a late conflict on a completed receipt. Record the justification in the evidence record. A final business fact remains immutable. Any compensation is a separate product operation.

Lock the receipt, check authority, conflicts and job state, then commit audit and queue changes together. Retry revives stopped jobs or links one replacement for missing work. Conflict decisions leave other cases open. After lost replies or uncertain commits repeat the exact request and operation UUID. Use fresh UUIDs for new reviews.

Audit proves only operator action. Workers verify binding, provider evidence and facts. New disputes or holds may remain hidden until execution. Maintain incident restrictions. Closing receipts skips verification and never clears disputes or holds. Verify current receipt, job, product fact and required publication separately before resuming dependencies. Repeating POST cannot restart stopped jobs.

## Retention and rollback

Verify durable decisions before pruning completed jobs. Retain open obligations and cases, cancelled and exhausted work, operator audit, identity and equivalence evidence, historical comparison keys, bindings, facts and publication identities. No automatic expiry is approved. Before reducing closed history agree replay, backup, investigation and privacy windows. Prove late duplicates and resolved conflicts remain recognizable. On rollback suspend intake, preserve evidence and retain compatible workers and decoders for every stored version. Reconcile missed deliveries after reopening.

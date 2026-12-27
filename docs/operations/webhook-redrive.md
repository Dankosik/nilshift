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

After the additive recovery migration, the database administrator provisions a dedicated login named after the product database with suffix `_operator`. Apply the deployment webhook operator grants in that database. Enroll this login in `app.webhook_operators` for exactly the trusted source, including account, environment and product scope. This grants authority across objects in that source. Omit enrollment when the owner cannot authorize the entire scope.

Keep this credential exclusively in the trusted maintenance runner. Its SQL grants allow queue mutation. The runner enforces source and action restrictions, so do not distribute its login to humans, API servers or workers. Use a bounded connection pool with verified TLS, SCRAM and finite operation deadlines. Require an authenticated owner and a protected evidence record identifying the reviewer, object, source and authorized disposition. The runner needs no provider credentials or access to product facts.

When upgrading, stop old maintenance runners, deploy compatible workers and reapply the operator grants to remove legacy product permissions. Check effective privileges including inherited roles. Keep maintenance paused during rollback until runner and grants agree.

## Decide and verify

Use the shared recovery operation with the trusted source, receipt UUID, a fresh operation UUID and the UUID of the protected evidence record. Include the specific conflict UUID when resolving a case. Never put provider payloads, recipient data, secrets or free-form notes in the request or telemetry.

* **Retry** checks a pending receipt after exhaustion, cancellation or loss of the job. A running, scheduled or otherwise active job must settle first. Repair the underlying failure before authorizing more work.
* **Resume** permits return from a reviewed block. The original signed projection remains authoritative. Each conflicting variant needs its own decision. Outstanding conflicts prevent resumption.
* **Close** retires a reviewed obligation without further processing, or resolves a late conflict on a completed receipt. Record the justification in the evidence record. A final business fact remains immutable. Any compensation is a separate product operation.

The operation locks the receipt, checks authority, conflicts and job state, then records the audit decision together with any queue change. A retry revives the stopped job or links a single replacement for missing work. A conflict decision leaves other outstanding cases open. After a lost response or unknown commit, repeat exactly the same request with the original operation UUID. A new review requires a new UUID.

The audit confirms the operator action only. The ordinary worker checks the binding, provider evidence and existing facts. Until it runs, a new dispute or delivery hold may remain undetected. Keep any incident restrictions in place. Closing a receipt skips this check and never clears a product dispute or hold. Verify the current receipt, job, product fact and any required publication separately before resuming dependent work. Repeating the original POST cannot restart a stopped job.

## Retention and rollback

Prune completed queue rows only after verifying the durable decision. Keep open obligations and cases, cancelled and exhausted work, the operator audit, identity and equivalence evidence, historical comparison keys, product bindings, facts and publication identities. No automatic expiry is approved. Before reducing closed data, agree replay, backup, investigation and privacy windows and demonstrate that a late duplicate and an already resolved conflict remain recognizable. During rollback suspend new intake, preserve these records and retain compatible workers and decoders for every stored version. Reconcile missed deliveries after resuming intake.

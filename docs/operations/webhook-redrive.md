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

Keep this credential exclusively in the trusted, access-controlled maintenance runner. Its SQL grants include queue mutation and product review holds. Do not distribute it to humans, API servers or workers. Use a bounded connection pool with verified TLS, SCRAM and finite operation deadlines. Require an authenticated owner and an approved evidence record identifying the reviewer, object, source and authorized disposition. Use a restricted Stripe test reader for payments. For Resend, use the original signed projection and the source’s recipient comparison keys. Never give the runner charge or send authority.

## Decide and verify

Invoke the product's internal recovery operation. Supply the receipt UUID, a fresh operation UUID and the UUID of the protected evidence record. Include the specific conflict UUID when resolving a case. Never put provider payloads, recipient data, secrets or free-form notes in the request or telemetry.

* **Retry** checks a pending receipt after exhaustion, cancellation or loss of the job. A running, scheduled or otherwise active job must settle first. Repair the underlying failure before authorizing more work.
* **Resume** permits return from a reviewed block. The original signed projection remains authoritative. Each conflicting variant needs its own decision. Outstanding conflicts prevent resumption.
* **Close** retires a reviewed obligation without further processing, or resolves a late conflict on a completed receipt. Record the justification in the evidence record. A final business fact remains immutable. Any compensation is a separate product operation.

When external evidence is required, the operation checks it before taking locks. Under lock it checks the current obligation, conflicts, job, binding and product evidence. A matching fact completes the receipt as `already_applied`. Contradictory or insufficient evidence blocks automatic recovery. When a retry is safe the operation revives the stopped job or atomically links a single replacement for missing work. Verify the decision by operation UUID and follow the current job through completion. Inspect the product fact and, where required, the original publication. After a lost response or unknown commit, repeat exactly the same request with the original operation UUID. A new review requires a new UUID.

The assessment can record a payment dispute or place a delivery on hold in the same transaction as the operator decision, even when it records no settlement or delivery fact. Check those records before resuming automatic processing.

## Retention and rollback

Prune completed queue rows only after verifying the durable decision. Keep open obligations and cases, cancelled and exhausted work, the operator audit, identity and equivalence evidence, historical comparison keys, product bindings, facts and publication identities. No automatic expiry is approved. Before reducing closed data, agree replay, backup, investigation and privacy windows and demonstrate that a late duplicate and an already resolved conflict remain recognizable. During rollback suspend new intake, preserve these records and retain compatible workers and decoders for every stored version. Reconcile missed deliveries after resuming intake.

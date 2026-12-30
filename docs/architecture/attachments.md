# Private attachments

[Building a service](../building-a-service.md) · [Recover independent histories](../operations/restore.md#when-attachment-confirmation-rolls-back)

PostgreSQL owns acceptance, confirmation and expiry. Before storage access reserve a unique opaque key, immutable length and SHA-256 per object or revision. Never reuse deleted keys. Keep history in PostgreSQL and one private object per key.

## What a product reuses

* **Storage.** The adapter configures the official client, creates only absent objects, verifies collisions, bounds reads and deletes by key. Bound error bodies and write acknowledgements separately from downloads because the SDK inspects them before returning. Reuse inputs after return. Direct SDK callers close bodies and use the adapter's safe error categories before logging or returning.
* **HTTP upload.** Require a nonempty binary body of known length. Startup rejects incomplete upload wiring and checks body limits, read capacity and storage time before final write and reply. Slow bodies can consume that time. Release database connections before transfer or storage access. When migrating stored content, read the recorded version and reject a missing or different version even if the bytes match.
* **Acceptance.** Load the authorized target before transfer. Recheck access, ownership, database time and state under lock even on mismatch. Compare against locked target. Fail closed on changed bindings or lost acceptance. For matching bytes, record acceptance if pending or return success without another write if already accepted. Report mismatches only after authorization so revocation prevails.
* **Download.** Verify every byte against authorized key, length and digest. Repeat query and withhold data on change. Later revocations apply next request. Serve private binary downloads under a fixed filename. HEAD checks identically without body. Custom responses use verified buffers before success headers.
* **Product.** Own permissions, content policy, admission, lifetime, confirmation, expiry and recovery. Size small-file buffers and concurrency from measured memory, transfer and shutdown behavior. Digests prove only integrity. Scan real files appropriately before publication. Services without files need no storage or workers.

## Prepare storage

Use a dedicated private, never-versioned bucket. Operators control management. Forbid independent expiry, overwrite and live deletion. Restrict API to conditional creation and reads and workers to deletion within their prefix. Neither needs listing. Back up independently for recovery.

Enforce [conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes-enforce.html). Test concurrent creation, rejection of unconditional overwrite, server SHA-256 checks, reads and repeated deletion independently. Providers may honor optional conditions without requiring them. Then every writer must use the adapter. To prevent direct overwrites require an enforcing gateway or different provider.

Prepare one client per process with verified TLS, explicit roots and mounted credentials. Invalid settings block startup. Outages must preserve database operations. Exclude names, keys, digests, URLs, credentials and bodies even from storage logs.

## Recover a client operation

Persist creation key and request until resolved. Replay under original identity for upload ID and deadline. Retain receipts through promised retries. Check status after interruption or uncertain commit, allowing for concurrent commit. Retry identical bytes and ID.

Provider checksum verification cannot guarantee immediate readability. Verify existing objects fully. Reject mismatches and never overwrite or delete after failure because another caller may have committed. Retry conflicts or missing objects later.

Only authors confirm verified ticket uploads before expiry. Staff need confirmation and current ticket access. Expired uploads require fresh intent. PostgreSQL supports authorized replay through storage outages and committed confirmation recovery past expiry. Require an explicit decision to accept or pause new uploads at startup. Protect promised transfers and retained reads when lowering admission.

## Cleanup and late writes

1. Before worker upgrade install grants and an updatable invoker-rights view. Expose one unique immutable key and next deletion time per terminal object. Workers read both and update only schedules. Enforce irreversible expiry and simultaneous scheduling in PostgreSQL. Index due work. Preserve table and schedules on rollback.
2. Supply bounded expiry, preview query and underlying privilege checks. Workers own periodic registration, claims, retry and progress. A direct cleanup batch keeps the pool whose permissions were checked at binding. Stop using it before releasing dependencies and preserve reported progress on error. Keep job identity stable without file keys.
3. Default cleanup off. Verify continuous ownership outside the database before either mode. Deployment approval cannot prove restore completeness. Stop and revoke old workers before switching. Preview counts expirations and deletion attempts without writes or storage calls.
4. Commit expiry even during outages. Stop on uncertainty. Only terminal expired rows authorize deletion. Check the first deletion budget at entry so successful expiry work can share the attempt deadline with storage. Reserve a full request window before each additional claim.
5. Claim one due row and schedule retry before releasing the connection. Distinguish denied access from a lost reply. Both preserve retry. Postpone after success only for current claims.
6. Keep deleting expired keys because uploads can finish late. Removal needs writes to stop and workers to revisit with storage available. No fixed deadline applies. Monitor oldest overdue age in deletion mode, backlog and recurring costs. Reconcile unknown objects and missing confirmed files separately against authorized inventory.

## Rollout and rollback

For an existing versioned installation, first back up the database and preserve the original bucket. Close admission, stop all API writers and workers, revoke old authority and account for in-flight operations. Keep the system isolated throughout the copy and schema change. Reserve a maintenance window for the exclusive schema lock.

Run the attachment migrator with `--copy-objects <file.yaml>` and normal migration database environment. Configure `Source` and `Destination` with distinct buckets and credentials. Grant exact-version reads at source, conditional creation and reads at destination. Copy verified or confirmed bindings by recorded version, verify bytes, preserve keys and check destinations. Rerun after interruption. Retry open reservations with original bytes. Isolate unknown source objects for review.

Once the full copy verifies, set `attachments.objects_copied` to `yes` for the migration role in the attachment database. Run normal migration on a fresh connection, then reset. Retain source backup and receipts. Check access, replay, download and preview before restoring deletion rights. Retained periodic jobs evaluate current database state without stored object IDs.

Before admitting new writes, rollback can restore the original database and bucket together. After new decisions, reconcile them and copy any new bytes before switching back, or repair forward. If database history may be incomplete, [stop expiry as well](../operations/restore.md#when-attachment-confirmation-rolls-back).

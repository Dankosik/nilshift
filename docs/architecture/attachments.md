# Private attachments

[Building a service](../building-a-service.md) · [Recover independent histories](../operations/restore.md#when-attachment-confirmation-rolls-back)

PostgreSQL owns the decision to accept, confirm or expire a file. Before any storage request, reserve a unique opaque key and an immutable expected length and SHA-256. Never reassign a key, including after deletion. A private bucket stores one object at that address. Products that retain revisions give each revision a separate key and keep their history in PostgreSQL.

## What a product reuses

The storage adapter configures the official client, writes a single object only if absent, verifies collisions, bounds reads and deletes by key. The caller can reuse its input after the call returns. Direct SDK callers close response bodies and translate errors before logging or returning them.

The HTTP upload flow accepts a nonempty binary body with a known expected size. It checks at startup that uploads fit the server body limit, reads can cover uploads and the request leaves time for storage before the final write and reply. A slow body can use the remaining time. Release database connections before reading request bodies or calling storage.

Load the authorized target before transfer. Under row lock recheck access, ownership, database time and state even on mismatch. Compare against that locked target. Fail closed on changed bindings or lost acceptance. Record acceptance only if bytes match and the target remains pending. Report mismatches after authorization so revocation can prevail.

Query authorized key, length and digest. The platform verifies all bytes, repeats the query and withholds the buffer on change. Standard HTTP forces private binary download with a fixed filename. HEAD checks identically without a body. For custom responses use the authorized buffer and delay success headers until verification. Later revocations apply next request.

The product owns permissions, content policy, admission, lifetime, confirmation, expiry and recovery. The workflow buffers small files. Size the body and concurrency limits together using measured memory, transfer time and shutdown behavior. A digest establishes integrity only. Require appropriate scanning before publication when handling real files. Services without files need no object store or background processing.

## Prepare storage

Use a dedicated private bucket that has never been versioned. Keep bucket management with the operator and forbid independent expiry, overwrite and deletion of live objects. Grant the API conditional creation and read access within its prefix. Give the worker only deletion within that prefix. Neither needs listing. Protect against accidental deletion with an independent backup if recovery is required.

Enforce [conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes-enforce.html) on the storage boundary. Qualify concurrent creation, rejection of unconditional overwrites, server-side SHA-256 validation, reads and repeated deletion independently. A compatible endpoint may honor the precondition without enforcing its presence. In that case the guarantee depends on every writer using the adapter. Require an enforcing gateway or a different provider if direct writers must be prevented from overwriting.

Use verified TLS, explicit trust roots and mounted credentials. Keep filenames, keys, digests, URLs, credentials and bodies out of diagnostics throughout the request path, including storage logs. Prepare one client per process. Reject invalid local settings at startup and keep database operations available during a storage outage.

## Recover a client operation

Save the creation key and original request until the outcome is known. Replay them under the same identity to recover the upload ID and deadline. Check status after an interrupted transfer or an uncertain commit. Retry the same bytes and ID. A status read can race a pending commit. Keep receipts for the entire promised retry window.

Conditional writes rely on provider checksum verification. Readability may lag. Verify existing objects in full before acceptance. Reject mismatches. Never overwrite or delete after failed uploads because concurrent callers may have committed. Retry recovery later on conflicts or missing objects if needed.

Only ticket authors may confirm verified uploads before expiry. Staff need current ticket access and confirmation to see files. Authorized recovery of committed confirmation survives expiry. Expired uploads need fresh intent. PostgreSQL serves accepted-byte and confirmation replay through storage outages. Lower admission limits must preserve promised transfers and reads of retained files.

## Cleanup and late writes

Install cleanup view and grants before worker upgrade. Expose one unique immutable key and next deletion time per terminal object through an updatable invoker-rights view. Workers read both and update only schedules through the view. Preserve table and schedules on rollback. Enforce irreversible expiry and simultaneous scheduling in the database. Index due work.

Supply a bounded expiry operation, a preview query counting due expirations and deletion attempts, and a check of the underlying product privileges. The worker owns periodic registration, claims, retry timing and progress reports. Keep the job identity stable across releases. Jobs carry no file keys.

Cleanup starts disabled. Confirm continuous ownership history outside the database before enabling either mode. A deployment setting records approval and cannot prove that a restored copy is complete. Preview counts due expirations and scheduled deletions without changing rows or contacting storage. Stop old workers and revoke their authority before changing modes.

In deletion mode commit expiry first even during storage outages. Stop on uncertain commit. Only terminal expired rows authorize deletion. Claim one due row and schedule retry before releasing the connection. Retry survives interruption and lost replies. Postpone checks after success only for current claims.

Uploads can finish after deletion. Retain expired keys and repeat deletion periodically. Removal requires writes to stop and workers to revisit rows with storage available. No fixed removal time exists. Monitor oldest overdue age, backlog and recurring costs. Reconcile unknown objects and missing confirmed files separately against authorized inventory.

## Rollout and rollback

For an existing versioned installation, first back up the database and preserve the original bucket. Close admission, stop all API writers and workers, revoke old authority and account for in-flight operations. Keep the system isolated throughout the copy and schema change. Reserve a maintenance window for the exclusive schema lock.

Run the attachment migrator with `--copy-objects <file.yaml>` and normal migration database environment. Configure `Source` and `Destination` with distinct buckets and credentials. Grant exact-version reads at source, conditional creation and reads at destination. Copy verified or confirmed bindings by recorded version, verify bytes, preserve keys and check destinations. Rerun after interruption. Retry open reservations with original bytes. Isolate unknown source objects for review.

Once the full copy verifies, set `attachments.objects_copied` to `yes` for the migration role in the attachment database. Run normal migration on a fresh connection, then reset. Retain source backup and receipts. Check access, replay, download and preview before restoring deletion rights. Retained periodic jobs evaluate current database state without stored object IDs.

Before admitting new writes, rollback can restore the original database and bucket together. After new decisions, reconcile them and copy any new bytes before switching back, or repair forward. If database history may be incomplete, [stop expiry as well](../operations/restore.md#when-attachment-confirmation-rolls-back).

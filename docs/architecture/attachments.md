# Private attachments

[Building a service](../building-a-service.md) · [Recover independent histories](../operations/restore.md#when-attachment-confirmation-rolls-back)

PostgreSQL owns the decision to accept, confirm or expire a file. Before any storage request, reserve a unique opaque key and an immutable expected length and SHA-256. Never reassign a key, including after deletion. A private bucket stores one object at that address. Products that retain revisions give each revision a separate key and keep their history in PostgreSQL.

## What a product reuses

The storage adapter configures the official client, writes a single object only if absent, verifies collisions, bounds reads and deletes by key. The caller can reuse its input after the call returns. Direct SDK callers close response bodies and translate errors before logging or returning them.

The HTTP upload flow accepts a nonempty binary body with a known expected size. It checks at startup that uploads fit the server body limit, reads can cover uploads and the request leaves time for storage before the final write and reply. A slow body can use the remaining time. Release database connections before reading request bodies or calling storage.

Load the authorized target before transfer. Recheck access, ownership, database time and current state under the row lock, even on a content mismatch. Compare the observation with that locked target. A changed binding or lost acceptance fails closed. Matching bytes require a write only if the target is still pending. The handler reports a mismatch after the final access check, so a revocation can take precedence.

For downloads, supply a query returning the authorized key, length and digest. The platform verifies all bytes against that binding, then repeats the query and withholds the buffer on any change. The standard HTTP response forces a private binary download with a fixed filename. HEAD performs the same checks and omits the body. For custom responses use the authorized buffer directly and send successful headers only after verification. A revocation after the final check takes effect on the next request.

The product owns permissions, content policy, admission, lifetime, confirmation, expiry and recovery. The workflow buffers small files. Size the body and concurrency limits together using measured memory, transfer time and shutdown behavior. A digest establishes integrity only. Require appropriate scanning before publication when handling real files. Services without files need no object store or background processing.

## Prepare storage

Use a dedicated private bucket that has never been versioned. Keep bucket management with the operator and forbid independent expiry, overwrite and deletion of live objects. Grant the API conditional creation and read access within its prefix. Give the worker only deletion within that prefix. Neither needs listing. Protect against accidental deletion with an independent backup if recovery is required.

Enforce [conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes-enforce.html) on the storage boundary. Qualify concurrent creation, rejection of unconditional overwrites, server-side SHA-256 validation, reads and repeated deletion independently. A compatible endpoint may honor the precondition without enforcing its presence. In that case the guarantee depends on every writer using the adapter. Require an enforcing gateway or a different provider if direct writers must be prevented from overwriting.

Use verified TLS, explicit trust roots and mounted credentials. Keep filenames, keys, digests, URLs, credentials and bodies out of diagnostics throughout the request path, including storage logs. Prepare one client per process. Reject invalid local settings at startup and keep database operations available during a storage outage.

## Recover a client operation

Save the creation key and original request until the outcome is known. Replay them under the same identity to recover the upload ID and deadline. Check status after an interrupted transfer or an uncertain commit. Retry the same bytes and ID. A status read can race a pending commit. Keep receipts for the entire promised retry window.

A successful conditional write relies on the provider verifying the submitted checksum. It does not prove immediate readability. If the key exists, read and verify the entire existing object before accepting it. Refuse mismatches and never overwrite or delete on a failed upload. A concurrent caller may already have committed. A conflict or missing object during recovery can require a later retry.

In the ticket service, only the author may confirm a verified upload before expiry. Only confirmed files are visible to staff with current ticket access. Committed confirmation remains recoverable after the deadline under current access. An expired upload requires a new intent. Replays of accepted bytes and confirmation use PostgreSQL even during storage outages. Preserve transfer capacity for prior promises and read capacity for all retained files when reducing admission.

## Cleanup and late writes

Install the cleanup view and role grants before upgrading the worker. Use an updatable view with invoker rights over the product's terminal rows. Expose one unique immutable key per object and its next deletion time. Allow the worker to read both fields and update only the schedule through the view. Keep the original table and existing schedules during rollback. Product expiry must make each terminal key due in the same transaction and prevent revival. Enforce this in the database and index due work.

Supply a bounded expiry operation, a preview query counting due expirations and deletion attempts, and a check of the underlying product privileges. The worker owns periodic registration, claims, retry timing and progress reports. Keep the job identity stable across releases. Jobs carry no file keys.

Cleanup starts disabled. Confirm continuous ownership history outside the database before enabling either mode. A deployment setting records approval and cannot prove that a restored copy is complete. Preview counts due expirations and scheduled deletions without changing rows or contacting storage. Stop old workers and revoke their authority before changing modes.

In deletion mode the periodic worker commits expiry first, even during storage outages. An uncertain commit stops the pass. Only terminal expired rows authorize deletion. Claim one due row at a time and schedule its retry before releasing the database connection. A lost response or interruption leaves that retry in place. A successful deletion moves the next check further out only if the claim is still current.

An in-flight upload may finish after any successful deletion. Retain the expired key and periodically delete it again. Eventual removal requires that writes eventually stop and the worker continues to reach the row with storage available. Monitor the oldest overdue work, backlog, and recurring request cost. There is no fixed final deletion time. Reconcile unknown objects and missing confirmed files separately against an authorized inventory.

## Rollout and rollback

For an existing versioned installation, first back up the database and preserve the original bucket. Close admission, stop all API writers and workers, revoke old authority and account for in-flight operations. Keep the system isolated throughout the copy and schema change. Reserve a maintenance window for the exclusive schema lock.

Run the attachment migrator with `--copy-objects <file.yaml>` and the normal migration database environment. Supply `Source` and `Destination` storage configurations with separate bucket names and credentials. Grant the source reader exact-version access and the destination writer conditional creation and read access. The copy reads each verified or confirmed binding by its recorded version, verifies its bytes, writes under the same key and checks the destination. Rerun after interruption. Open reservations can retry with their original bytes. Preserve unknown objects in the isolated source for separate review.

After verifying the complete copy, authorize the schema change by setting `attachments.objects_copied` to `yes` for the migration role in the attachment database. Run the normal migrator on a fresh connection, then reset that setting. Keep the source backup and receipts. Check access, replay, download and preview before restoring deletion authority. Retained periodic jobs carry no object identities and evaluate the current database state when they run.

Before admitting new writes, rollback can restore the original database and bucket together. After new decisions, reconcile them and copy any new bytes before switching back, or repair forward. If database history may be incomplete, [stop expiry as well](../operations/restore.md#when-attachment-confirmation-rolls-back).

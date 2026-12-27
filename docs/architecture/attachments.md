# Private attachments

[Building a service](../building-a-service.md) · [Recover independent histories](../operations/restore.md#when-attachment-confirmation-rolls-back)

PostgreSQL records which version a staff member with current ticket access may download. A private, versioned bucket stores its bytes. Confirmation changes one database row. A later write under the same key cannot replace the accepted version.

## What a product reuses

The HTTP layer bounds reads and owns connection reuse. The storage adapter configures the official S3 client, writes a single object and reads back the returned version. It checks the version, complete length and SHA-256 before returning a reference or a buffer. A failed write can leave an object behind. The caller can reuse its input after the call returns. Direct SDK callers close response bodies and translate errors before logging or returning them.

The upload handler needs an authorized target lookup and a conditional write under current permissions. It validates the binary input and checks versioning, upload and readback under one deadline, leaving time for the write and HTTP reply. The write receives either a mismatch, a replay or a verified version. Recheck access even on a mismatch. Choose fixed public problem codes and titles for expired uploads and mismatched content. The HTTP layer carries each code through the response, access log and telemetry.

For downloads, provide one query that returns the authorized key, version, size and digest. The platform repeats the query after verifying the bytes and withholds the buffer on any change. Send successful headers only after that call returns.

The product owns authorization, format and content policy, upload lifetime, confirmation, reconciliation decisions and retention. The example buffers small files and pays for a second read on upload. Set the size and concurrency limits together using measured memory, transfer time and shutdown behavior. Matching a digest proves integrity only. Require appropriate scanning before publication when handling real files. Services without files need no object store, credentials or background processing.

## Prepare storage

Use a private bucket dedicated to a single storage location. Enable versioning before accepting uploads. Exclude lifecycle rules that could remove referenced versions, including noncurrent ones. Changing the bucket or endpoint to a different dataset requires an explicit migration. Qualify the provider with concurrent writes, exact version reads, paginated listings and repeated version-specific deletion.

Use verified TLS, explicit trust roots and mounted credentials. Keep bucket management with the operator. Allow the API to check versioning, put objects and read specific versions. Give cleanup separate rights to enumerate versions, verify the accepted version and delete individual versions within the dedicated scope. Treat bucket listing as sensitive. Keep filenames, keys, versions, continuation markers, digests, URLs, credentials and bodies out of diagnostics throughout the request path. Check storage logs on rejected writes as well as successes.

Prepare a single storage client per process before opening the database. Reject invalid local settings at startup. Check remote write capabilities on the file path so an outage leaves database operations available, including after a restart. Release the database connection before reading the request or calling storage.

Set separate ceilings for admission, transfer and retrieval. The first applies only to newly won intents. Keep the HTTP body limit and transfer capacity high enough for every promised retry. Retain the read capacity of all confirmed files throughout their availability period, even after the transfer window ends.

## Recover a client operation

Save the creation key and original request until the outcome is known. Replay them under the same identity to recover the upload ID and deadline. Check status after an interrupted transfer or an uncertain commit. Retry the same bytes and confirm the same ID. A status read can race a pending commit. Keep receipts for the entire promised retry window.

The first verified upload wins under a row lock after the service rechecks permission and database time. Matching retries use the stored decision. Only the author may confirm a verified upload before expiry. Committed confirmation remains recoverable after the deadline under current access. An expired upload requires a new intent. Each download checks staff access and the exact confirmed binding before storage and again before sending headers. A revocation after that final check can take effect on the next request.

## Rollout and rollback

Apply additive migrations with a separate migrator. Include the scan cursor snapshot and its worker privilege check for a new owner. Existing Attachments installations keep their own cursor and pending jobs. Bind each cursor to a single bucket and prefix. Changing either requires a separate migration and a full pass. Verify runtime grants, deploy compatible readers and enable new uploads.

Cleanup starts disabled. Require the operator to establish continuous ownership history outside the database before enabling either mode. A deployment setting records approval and cannot prove that a restored copy is complete. Start in report mode, which commits expiry even when storage is offline. Review a complete pass, including discrepancies and overdue work, before granting version deletion. Stop all previous workers and revoke their authority before changing mode. A mode change restarts the scan and clears previous completion evidence.

Supply a bounded expiry transaction using database time and a current owner decision by key. An unknown expiry commit stops the pass before any storage request. The worker resumes by the key and version together. After a successful deletion it lists from the same position again. After a lost response it leaves progress unchanged and checks storage again on a later pass. A concurrent cursor update stops the older scan. Only disclose candidates to authorized operators.

Keep every version of an active upload. Keep the confirmed version and remove only proven surplus versions while the accepted one is present. Retain expiry records so future passes catch late writes. Preserve ambiguous objects and investigate missing versions. Track the last complete pass across restarts. A successful page alone says nothing about the remaining inventory.

This cleanup policy relies on immutable terminal decisions and exclusive control of deletion. If an independent lifecycle rule can remove the accepted copy or a hold can change during deletion, leave automatic deletion disabled. Cursor revisions coordinate scan progress only.

For an application rollback, close admission to new intents and disable physical deletion. Drain old workers before changing their privileges. Keep compatible readers and writers for status, authorized replays and existing uploads. Preserve the request size budget for previously accepted metadata and file bodies throughout their retry window. Retain the schema, receipts and stored versions. If database history may be incomplete, [stop expiry as well](../operations/restore.md#when-attachment-confirmation-rolls-back).

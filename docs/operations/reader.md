# Deploy a PostgreSQL reader

Use the authoritative database when publication, revocation or delivery depends on the latest committed state. A read-only login alone cannot establish replica freshness. Keep the primary target checks and use grants to constrain the reader.

## Release order

1. Select the product's migration profile and rehearse it against a copy of the previous release. Keep its embedded SQL and checksums intact. Add a migrator-owned view in the application schema with only the rows and fields this process may read. For split Invitations mail, return the revocation status and withhold the revoked address. Local mail and split mail have separate histories and require an explicit transition before switching.
2. Run the migrator, then verify the existing writer still works. A plan describes the files and runtime roles. A successful release also verifies the database even when it applies no changes. On a failed postcondition, keep new writers stopped, inspect the ledger and append a correction for committed changes.
3. In the product database, provision a dedicated login named after the database with suffix `_reader`. Use a separate SCRAM credential with no role memberships, ownership or administrative privileges. In one operator transaction, set `nilshift.reader_view` locally to the **unqualified** view name and apply the deployment reader grants. For split Invitations use `invitation_mail_source`. The reader needs connection permission, schema usage and view selection only. This step is separate from application and worker bootstrap.
4. Connect with the new login over verified TLS. Check the target, grants and actual projection before directing traffic to it. Verify a permitted read, a current revocation, denial of writes and denial of direct access to private tables, sessions, receipts and the queue where present. Repeat migration verification after provisioning. Keep routine health checks limited to the required read.
5. Switch only the dedicated reader process. Keep the previous binary and its matching configuration available until the old instances drain. Then remove the application credential from the reader deployment. A failed reader must stay unavailable. Roll back using the compatible previous deployment while retaining the additive view, or correct grants forward.

## Membership locks

A writer may need to hold a membership row lock through commit while a concurrent administrator can revoke membership. Grant the application column-level update permission on a generated constant such as `lock_anchor` to allow a locking read. Keep permission to change membership fields with the administrator. Check authorization under the lock inside the write transaction, including receipt replay where current rights govern disclosure. A committed revocation must apply before a later writer proceeds.

[Schema releases](release.md#schema-and-database-releases) · [Operations](README.md)

# Deploy a PostgreSQL reader

Use the authoritative database when publication, revocation or delivery depends on the latest committed state. A read-only login alone cannot establish replica freshness. Keep the primary target checks and use grants to constrain the reader.

## Release order

1. Select the product's migration profile and rehearse it against a copy of the previous release. Keep its embedded SQL and checksums intact. Add a migrator-owned view in the application schema with only the rows and fields this process may read. For split Invitations mail, return the revocation status and withhold the revoked address. Local mail and split mail have separate histories and require an explicit transition before switching.
2. Run the migrator, then verify the existing writer still works. A plan describes the files and runtime roles. A successful release also verifies the database even when it applies no changes. On a failed postcondition, keep new writers stopped, inspect the ledger and append a correction for committed changes.
3. In the product database, provision a dedicated login named after the database with suffix `_reader`. Use a separate SCRAM credential with no role memberships, ownership or administrative privileges. In one operator transaction, set `nilshift.reader_view` locally to the **unqualified** view name and apply the deployment reader grants. For split Invitations use `invitation_mail_source`. The reader needs connection permission, schema usage and view selection only. This step is separate from application and worker bootstrap.
4. Connect with the new login over verified TLS. Check the target, grants and actual projection before directing traffic to it. Verify a permitted read, a current revocation, denial of writes and denial of direct access to private tables, sessions, receipts and the queue where present. Repeat migration verification after provisioning. Keep routine health checks limited to the required read.
5. Switch only the dedicated reader process. Keep the previous binary and its matching configuration available until the old instances drain. Then remove the application credential from the reader deployment. A failed reader must stay unavailable. Roll back using the compatible previous deployment while retaining the additive view, or correct grants forward.

## Membership locks

Use the [write transaction](../building-a-service.md#choose-the-transaction-boundary) when a grant must survive until commit. Keep the dedicated reader on its read-only projection.

PostgreSQL requires `UPDATE` on at least one column for a locking read. Grant it only on a generated column whose value the application cannot control. If none exists, use a generated constant. For example, assume one membership per workspace and user.

```sql
ALTER TABLE app.membership ADD COLUMN lock_anchor boolean GENERATED ALWAYS AS (true) VIRTUAL;
GRANT SELECT (workspace_id, user_id, can_edit), UPDATE (lock_anchor)
    ON app.membership TO product_app;
```

Check effective privileges at release. Adding a column grant leaves any wider grants in place. Keep membership creation, deletion and changes to identity or permissions with the administrator. The application can still set the generated column to `DEFAULT`, so check for triggers that act on every update.

In the write callback, bind the target workspace and verified user. Require a matching row before proceeding. Treat a missing row as denial and propagate database errors, including lock timeouts.

```sql
SELECT 1 FROM app.membership
WHERE workspace_id = $1 AND user_id = $2 AND can_edit
FOR SHARE;
```

Shared locks let other authorized writers check the same grant concurrently. They block updates to permission flags and deletion of the row. `FOR KEY SHARE` allows non-key updates. Every revocation path must change a locked row. A lock on membership alone cannot protect a decision that also depends on a role stored elsewhere or on the absence of a ban.

Verify both orders under Read Committed with the real application login and a separate administrator. If the writer locks first, revocation waits for the transaction to end. If the administrator updates first and commits, the waiting query rechecks the predicate and returns no row. Verify that the application cannot grant itself access, and retry a saved request after revocation to confirm the product's disclosure rule.

[Schema releases](release.md#schema-and-database-releases) · [Operations](README.md)

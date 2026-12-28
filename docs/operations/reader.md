# Deploy a PostgreSQL reader

Use the authoritative database when publication, revocation or delivery depends on the latest committed state. A read-only login alone cannot establish replica freshness. Keep the primary target checks and use grants to constrain the reader.

## Release order

1. Rehearse the product migration profile on a previous release copy. Preserve embedded SQL and checksums. Add a migrator-owned application view limited to permitted rows and fields. Split Invitations mail returns revocation status and withholds revoked addresses. Switching between separate local and split histories requires explicit transition.
2. Run the migrator, then verify the existing writer still works. A plan describes the files and runtime roles. A successful release also verifies the database even when it applies no changes. On a failed postcondition, keep new writers stopped, inspect the ledger and append a correction for committed changes.
3. Separately from application and worker bootstrap, provision a database-named login with suffix `_reader`, distinct SCRAM credential and no memberships, ownership or admin rights. In one operator transaction set `nilshift.reader_view` locally to the **unqualified** view (`invitation_mail_source` for split Invitations) and apply reader grants. Allow only connection, schema usage and view selection.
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

Test both orders under Read Committed with real application and separate administrator logins. A writer locking first delays revocation through transaction end. An administrator updating and committing first forces predicate recheck and no row. Verify the application cannot grant itself access. Retry a saved request after revocation to check disclosure.

[Schema releases](release.md#schema-and-database-releases) · [Operations](README.md)

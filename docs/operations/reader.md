# Deploy a PostgreSQL reader

Read-only credentials cannot prove freshness. Keep primary checks for current publication, revocation and delivery decisions. Restrict access through grants.

## Release order

1. Rehearse on a previous release copy. Preserve SQL and checksums. Add a migrator-owned application view limited to authorized rows and fields. For example, a split mail-source view can expose revocation status while withholding revoked recipient addresses. Transitions between local and split histories need explicit cutover.
2. Review files and roles in the plan. Migrate, verify live postconditions even on no-op runs and test the existing writer. On failure stop new writers, inspect history and append corrections for committed changes.
3. Outside application and worker bootstrap create a database-named `_reader` login with distinct SCRAM credential and no memberships, ownership or admin rights. In one operator transaction set `nilshift.reader_view` locally to the **unqualified** view name in `app` (for example, `mail_source`). Grant only connection, schema usage and view selection.
4. Verify target, grants and actual projection over verified TLS. Test permitted reads, current revocation and denial of writes and direct table, session, receipt and queue access. Repeat migration verification. Probe only required reads.
5. Switch only readers. Keep previous binary and settings until drain, then remove application credentials. Fail closed. Roll back compatibly retaining the added view or fix grants forward.

## Membership locks

Hold grants through commit in the [write transaction](../building-a-service.md#choose-the-transaction-boundary). Keep dedicated readers read-only. Locking reads require `UPDATE` on one column. Choose a generated column beyond application control or add a generated constant. Assume one membership per workspace and user.

```sql
ALTER TABLE app.membership ADD COLUMN lock_anchor boolean GENERATED ALWAYS AS (true) VIRTUAL;
GRANT SELECT (workspace_id, user_id, can_edit), UPDATE (lock_anchor)
    ON app.membership TO product_app;
```

Verify effective privileges at release. Column grants leave broader rights intact. Reserve membership, identity and permission changes for administrators. Check update triggers because applications can assign `DEFAULT` to generated columns.

Bind workspace and verified user in the write callback. Deny missing rows and propagate errors including lock timeouts.

```sql
SELECT 1 FROM app.membership
WHERE workspace_id = $1 AND user_id = $2 AND can_edit
FOR SHARE;
```

Shared locks allow concurrent checks but block permission updates and deletion. `FOR KEY SHARE` permits non-key updates. Every revocation path must touch a locked row. Membership alone cannot cover external roles or absent bans.

Test Read Committed with separate real application and administrator logins. Writer first delays revocation until transaction end. Administrator first forces recheck after commit and returns no row. Verify self-grant denial and post-revocation replay disclosure.

[Schema releases](release.md#schema-and-database-releases) · [Operations](README.md)

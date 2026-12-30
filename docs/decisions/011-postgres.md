# ADR 011 — Service-owned PostgreSQL data and schema releases

## Decision

Give each stateful service a database. Isolate roles by process.

| Role | Authority |
| --- | --- |
| Cluster operator | Provision databases, schemas, logins, network and backups. Never run applications |
| Migrator | Own objects, run separate DDL and grant least table/column rights. Never serve traffic |
| Application | DML after verified migration. No DDL, temporary objects or ledger access |
| Worker | Dedicated login and pool for required queues and business projections |
| Reader | Published projection only. No writes, queues or migrations |
| Maintenance | Procedure-specific evidence and reconciliation, repair or deletion rights outside request handling |

* **Sessions.** Exercise one native TLS-verified SCRAM pool per process, role and purpose at startup. Verify database, login, role, schema and search path on connection. Idle sessions can outlive grants. Default to writable primary. Current revocation reads may explicitly accept write-disabled primaries. Reject standbys because lag can hide revocation.
* **Transactions.** Bound connection, lock, statement and idle-in-transaction waits. Use one transaction without extra connections or network calls. A confirmed constraint rejection at commit establishes rollback. A lost commit reply leaves the outcome uncertain. Reconcile by scoped key. Preserve completed business decisions when a local deadline expires afterward.
* **Receipts.** Uniqueness elects one writer. Under Read Committed, losers read winners in a subsequent statement, verify current access and compare intent before replay or refusal. A successful replay can return an existing result only if it survives rollback of the current attempt. An absent or unknown transaction decision aborts the write.
* **Migrations.** Embed SQL and postconditions in a separate one-shot binary. Bind queue installation to its role checks. Extend a migration profile by adding checks without replacing its requirements or changing earlier plans. Exclude migration engines and startup DDL from serving processes and workers. Lint in CI. Hold one verified session's advisory lock through checksum checks, queue updates, append-only SQL, invalid-index and postcondition checks even on no-op runs.

## Runtime storage checks

When an existing host supplies the pool, verify the same session, schema, role and access requirements. Give each transaction one owner. A receipt command manages lookup, commit and rollback. A producer joining a supplied transaction records its work there and returns control to the caller. The caller must handle conflicts and failures before committing and owns recovery of the complete operation.

Check session profile on connection and plan writes and structural checks at startup. Readiness pairs primary or writable status with current access through the working pool. Each component verifies its required operations. Receipt writers check recording and recovery. Outage replay may require only lookup and authorization. Projection readers verify restricted grants and usable queries. Products supply projections, locks and permissions.

Probe column access including filters and joins. Prefer the actual read with a zero-row limit to avoid depending on user data. Otherwise check required columns explicitly. Keep other columns private and verify write and lock rights separately. Requests still authorize callers and handle later failures.

## Rolling schema changes

Keep the verified migration session until the owner closes it. Do not rotate it on age or inactivity. A lost session ends the run because its advisory lock cannot be transferred. Migration sessions inherit the server's idle-in-transaction limit unless the operator sets one explicitly.

Keep exclusive table locks independent of row count where possible. Queued changes can block later reads before acquisition. Default migration waits are shorter than application waits to yield to traffic. Preserve that margin or request locks without waiting if retries are safe. Allow longer waits explicitly during maintenance. Limits apply per acquisition. PostgreSQL normally holds locks until transaction end.

Expand atomically with grants in a short transaction. Preserve old reads and define precedence during overlap. Derive missing values on read when safe. Otherwise backfill in bounded, resumable, separately committed batches preserving concurrent changes. Revisit skipped rows and verify completeness after old writers drain. Contract only after readers, retries and rollback targets release old dependencies.

## Reusing platform SQL

Run schema, grant and service checks together, even without pending SQL. Verify runtime roles exist, can log in, have correct schema scope and lack elevated privileges. Initial migration needs no runtime `CONNECT`. Name postconditions in offline plans and redacted diagnostics.

1. **Assemble.** Number complete schema and grant snapshots in one service sequence across inputs. Install tables before grants and enable River migration before queue grants. The optional helper appends in dependency order, prevents edits and duplicates and applies CI linting per service.
2. **Preserve.** Commit and embed the same files for plan and ledger independent of future platform releases or secondary registries. Match applied prefix, filenames and checksums. Missing evidence requires operator recovery. Add checks and forward fixes to existing tables without replaying creation or regenerating history.
3. **Validate.** Parse with the migration engine, separately from repository policy. Leave transaction boundaries to the engine so schema changes and history commit together. Lint for explicit transaction control before release. Verify required columns, types and constraints. Check that columns accept the values the service supplies. Write privileges alone cannot guarantee this. Preserve full timestamp precision for session and revocation deadlines so rounding cannot extend access or end revocation early. Session, inbox and mail writes name columns. Allow reordering and extra nullable columns while checking persistence, defaults, validated constraints and conflict arbiters. Review table-wide grants on new columns.
4. **Grant.** Local mail workers read and update deliveries. Creating subscribers also insert. Share single-role declarations across readiness and strict release checks rejecting unlogged tables, unlisted privileges and grants to other roles or `PUBLIC`. Use custom SQL for multi-role tables, views, functions and domain invariants.

## Rejected alternatives and trade-offs

* Wrapping `database/sql` in frameworks or ORMs hides native enqueue transactions and obscures constraint and commit classification.
* Use expand-contract and forward fixes. Avoid automatic down migrations. Roll back binaries only while they understand every stored row and obligation.
* Shared schemas couple releases, privileges and recovery. Startup DDL exposes serving roles. Separate lock sessions can disconnect during DDL.
* Revisit for transactional poolers (disable prepared-statement caching and use polling workers), cross-row serialization anomalies or stricter queue privileges.

[Operations](../operations/README.md) · [Release handoff](../operations/release.md)

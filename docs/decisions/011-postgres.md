# ADR 011 — Service-owned PostgreSQL data and schema releases

## Decision

Isolate relational state per service and separate schema management strictly from request serving:

* **Database and role separation.** Give each stateful service its own database. Separate these responsibilities according to the processes it runs.
  * *Cluster operator:* Provisions databases, schemas, logins, network rules, and backups; never used by running apps.
  * *Migrator role:* Runs out-of-band DDL, owns created objects, and grants explicit least-privilege table/column rights; never serves user traffic.
  * *Application role:* Connects only after migrations and postconditions pass; runs application DML without DDL, temp objects, or migration-ledger access.
  * *Worker role:* Uses a dedicated login and pool scoped strictly to required queue and business projections.
  * *Reader role.* Grant a dedicated source access only to its published projection. A separate reader needs no write, queue or migration access.
  * *Trusted maintenance.* Keep reconciliation, repair and destructive cleanup permissions separate from ordinary request handling. Give each operator only the evidence and actions needed for the assigned procedure.
* **Sessions.** Use one native pool per process, role and purpose with verified TLS and SCRAM. Verify database, login, role, schema access and search path on every physical connection. Default to writable primary. Readers needing current revocations may explicitly accept a write-disabled primary. Reject standbys because lag can hide revocation. Exercise pools at startup. Idle sessions can outlive grant changes.
* **Native transactions and explicit uncertainty.** Bound connection, lock, statement and idle-in-transaction waits. Services define atomic boundaries on a single transaction without opening a second pool connection or making network calls inside it. Distinguish confirmed rollback from an unknown commit outcome so callers can reconcile uncertainty by idempotency key.
* **Idempotency receipts:** Elect a single winning writer via scoped database uniqueness; under Read Committed isolation, a losing concurrent transaction reads the committed winner in a subsequent statement and compares semantic intent before replaying or rejecting.
* **Migrations.** Embed versioned SQL and postcondition queries in a separate one-shot migrator. Never run startup DDL in APIs or workers or link migration engines into serving binaries. Lint DDL in CI. Hold an advisory lock in one verified session through applied checksum checks, queue schema updates, append-only SQL, invalid-index checks and postcondition verification even on no-op runs.

## Runtime storage checks

The process chooses which operations must remain available. A connection check establishes the session profile when a physical connection opens. A readiness probe checks current access through the working pool. Evaluate the primary or writable requirement together with the operation's access predicate. Keep structural checks and planning of writes at startup.

Each component checks its own data. Receipt writers verify recording and recovery. Replay during write outages may need only lookup and current authorization. Projection readers require restricted grants and usable queries. Products supply projections, locks and permissions.

For each required operation, cover the database role's access to the columns it reads, including filters and joins. Prefer reusing a simple read with a zero-row limit so the probe follows the query without depending on any user's data. Where that is impractical, check the required columns explicitly. Keep unrelated columns private and check required write and lock privileges separately. The request still decides whether the caller is authorized and handles failures after the probe.

## Rolling schema changes

Keep exclusive table locks independent of row count where possible. Queued changes can block later reads before acquisition. Default migration waits are shorter than application waits to yield to traffic. Preserve that margin or request locks without waiting if retries are safe. Allow longer waits explicitly during maintenance. Limits apply per acquisition. PostgreSQL normally holds locks until transaction end.

Expand atomically with grants in a short transaction. Preserve old reads and define precedence during overlap. Derive missing values on read when safe. Otherwise backfill in bounded, resumable, separately committed batches preserving concurrent changes. Revisit skipped rows and verify completeness after old writers drain. Contract only after readers, retries and rollback targets release old dependencies.

## Reusing platform SQL

Choose schema and grant checks together per role. Every run, even without pending migrations, verifies runtime role existence, login, schema scope and absence of elevated privileges. Initial migrations need no prior `CONNECT` for runtime roles. Named postconditions appear in offline plans and redacted diagnostics. Products own ordered snapshots and releases.

Validate migration syntax with the same engine that applies it. Keep repository policy separate from parsing. A release must match the recorded prefix of applied files, including names and checksums. Missing evidence requires operator recovery before the release can proceed.

Check required columns, types and data constraints. Session, inbox and mail delivery writes name columns. Their checks allow additional nullable columns and reordered fields while verifying persistence, defaults, validated constraints and conflict arbiters. Review added data because table grants cover new columns.

Copy each selected schema or grant as a complete, newly numbered service migration. Alternatively append in dependency order with the repository helper, which protects released snapshots from edits and duplication and uses CI linting per service directory. Commit and embed snapshots so plan and checksum ledger share files independently of future platform releases or secondary registries. Maintain one sequence across directories or composed inputs. Install tables before grants and enable River migration before queue grants.

Choose producer rights explicitly. Local mail workers read and update application deliveries. Creating subscribers also need insert rights. Run matching platform privilege and schema checks alongside service checks every time. For single-role tables share one declaration between readiness and strict release checks rejecting unlogged tables, unlisted privileges and grants to other roles or `PUBLIC`. Use custom SQL for multi-role tables, views, functions and domain invariants. Preserve existing migrations, adopt checks directly and append corrections only. Never replay creation or regenerate history.

## Rejected alternatives and trade-offs

* **Framework SQL wrappers and ORMs:** Rejected because wrapping `database/sql` hides native transaction handles required by transactional job enqueues and obscures constraint and commit classification.
* **Automatic down migrations:** Rejected in favor of append-only expand-contract migrations and forward corrective fixes; rollback of application binaries is safe only while the predecessor still understands every written row and obligation.
* **Shared application schemas:** Rejected because sharing tables across services couples schema releases, grants, and disaster recovery.
* **Startup DDL and separate lock connections:** Rejected because request-serving binaries must not hold DDL rights, and a separate lock connection can drop while DDL continues executing.
* **Revisit when:** Transactional poolers (requiring disabled prepared-statement caching and poll-only workers), cross-row serializable anomalies, or stricter queue-table privilege boundaries alter the database profile.

[Operations](../operations/README.md) · [Release handoff](../operations/release.md)

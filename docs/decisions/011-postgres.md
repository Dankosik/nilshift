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
* **Physical sessions.** Use one native pool per process, role and purpose over verified TLS and SCRAM. Check the target database, login, role, schema access and search path on every new physical connection. Require a writable primary by default. A reader that needs current revocation data may explicitly accept a primary with writes disabled. Standbys remain ineligible because replication lag could hide a revocation. Exercise the pool during startup. An idle session can outlive a privilege change.
* **Native transactions and explicit uncertainty.** Bound connection, lock, statement and idle-in-transaction waits. Services define atomic boundaries on a single transaction without opening a second pool connection or making network calls inside it. Distinguish confirmed rollback from an unknown commit outcome so callers can reconcile uncertainty by idempotency key.
* **Idempotency receipts:** Elect a single winning writer via scoped database uniqueness; under Read Committed isolation, a losing concurrent transaction reads the committed winner in a subsequent statement and compares semantic intent before replaying or rejecting.
* **Out-of-band serialized migrations:** Ship versioned SQL migrations and postcondition verification queries embedded inside a separate one-shot migrator command—never run DDL during API or worker startup and never link migration engines into request-serving binaries. Lint migration DDL statically in CI, and execute migrations under a single verified database session holding an advisory lock across applied-migration checksum verification, job-queue schema updates, append-only SQL migrations, invalid-index checks, and postcondition verification (including on no-op runs).

## Runtime storage checks

The process chooses which operations must remain available. A connection check establishes the session profile when a physical connection opens. A readiness probe checks current access through the working pool. Evaluate the primary or writable requirement together with the operation's access predicate. Keep structural checks and planning of writes at startup.

Each shared component owns the checks for its own data. A receipt writer checks both recording and recovery. A process that explicitly promises replay through a write outage may require only lookup and current authorization. A projection reader needs both its restricted grants and a usable query. Products supply their own projections, locks and permissions.

For each required operation, cover the database role's access to the columns it reads, including filters and joins. Prefer reusing a simple read with a zero-row limit so the probe follows the query without depending on any user's data. Where that is impractical, check the required columns explicitly. Keep unrelated columns private and check required write and lock privileges separately. The request still decides whether the caller is authorized and handles failures after the probe.

## Rolling schema changes

Keep the duration of exclusive table locks independent of the number of business rows wherever possible. A queued schema change can block later reads before it acquires the lock. The default migration lock wait is shorter than the default application lock wait so a blocked migration can yield to traffic. Preserve that margin when tuning client budgets, or request the lock without waiting when the release can safely retry. A service can explicitly allow a longer wait during a maintenance window. This bounds each acquisition only. PostgreSQL normally retains the lock until transaction end.

Expand with a short, atomic change that includes the necessary grants. Keep the old representation readable and define which value wins during overlap. If readers can derive missing values safely, leave old rows in place. Otherwise backfill in separately committed, bounded batches that can resume without overwriting concurrent changes. Revisit skipped rows and verify completeness after old writers drain. Contract only after old readers, retries and rollback targets no longer depend on the previous representation.

## Reusing platform SQL

Choose the schema checks and grant checks together for the selected process roles. Every migration run automatically verifies the declared runtime roles (existence, login capability, schema scope, and absence of elevated database privileges, without requiring `CONNECT` before initial migrations finish) alongside named postcondition checks surfaced in both the offline migration plan and redacted failure diagnostics. The profile verifies the live database even when no migration is pending. The product still owns the ordered SQL snapshots and their release.

Validate migration syntax with the same engine that applies it. Keep repository policy separate from parsing. A release must match the recorded prefix of applied files, including names and checksums. Missing evidence requires operator recovery before the release can proceed.

Check the columns used by readers and writers, their types, and the constraints that protect stored data. Session, inbox, and mail delivery writes name their columns, so their checks allow additional nullable columns and different physical column order while still verifying table persistence, defaults, validated constraints, and conflict arbiters. Table-wide grants also cover new columns. Review access to any added data during expansion.

Copy each selected platform schema or grant as a complete, newly numbered service migration at assembly time—or append them in dependency order with the repository migration helper, which refuses to modify or duplicate released snapshots and lints individual service directories with the same validation used in CI. Commit that snapshot and embed it in the migrator. This keeps the plan and the checksum ledger on the same files, with no second version registry or dependency on a later platform release. Keep a single service sequence across one directory or composed inputs. Install tables before their grants and enable the River migration hook before granting queue access.

Select producer rights explicitly. A local mail worker reads and updates deliveries created by the application. An event subscriber that creates deliveries also needs permission to insert them. Pair the selected rights with the matching platform privilege and schema checks and the service's own checks on every run. Single-role business tables can share one table-access declaration between strict release checks (rejecting grants to other roles or `PUBLIC`, unlogged tables, and unlisted privileges) and lightweight runtime readiness probes, while custom SQL checks remain available for multi-role tables, views, functions, and domain invariants. When a table already exists, retain its original migration, adopt checks directly and append only the necessary corrections. Never replay a creation script or regenerate a historical snapshot.

## Rejected alternatives and trade-offs

* **Framework SQL wrappers and ORMs:** Rejected because wrapping `database/sql` hides native transaction handles required by transactional job enqueues and obscures constraint and commit classification.
* **Automatic down migrations:** Rejected in favor of append-only expand-contract migrations and forward corrective fixes; rollback of application binaries is safe only while the predecessor still understands every written row and obligation.
* **Shared application schemas:** Rejected because sharing tables across services couples schema releases, grants, and disaster recovery.
* **Startup DDL and separate lock connections:** Rejected because request-serving binaries must not hold DDL rights, and a separate lock connection can drop while DDL continues executing.
* **Revisit when:** Transactional poolers (requiring disabled prepared-statement caching and poll-only workers), cross-row serializable anomalies, or stricter queue-table privilege boundaries alter the database profile.

[Operations](../operations/README.md) · [Release handoff](../operations/release.md)

# Backend handoff and releases

[Operations overview](README.md) · [ADR 007](../decisions/007-release.md) · [Independent restore](restore.md)

Backend owners deliver tested source, immutable build inputs, migrations, operating contracts and portable diagnostics. Infrastructure and release owners approve artifacts, provision dependencies, manage secrets and trust roots and run rollouts. Passing repository checks alone never authorizes production.

## Provenance and immutable identity

Authenticate packages before promotion. Stop for missing scope, verification failures or digest mismatches.

* **Provenance.** Record revision, executable target, toolchain versions, platform, verification evidence and dependency and vulnerability audits.
* **Artifacts.** Deploy verified platform-specific image digests. Never use mutable tags or unverified rebuilds. Externalize configuration, secrets and trust. Embed versioned SQL and schema checks in the immutable migrator.
* **Licensing.** Inventory linked modules, base layers and operated components per release. Preserve required notices and source access for covered components such as MPL-2.0 modules.

## Schema and database releases

* **Migrator.** Run a dedicated one-shot binary with migrator credentials. Never issue DDL from APIs or workers. Withhold initial runtime access until migrations and checks pass.
* **History.** Lint DDL in CI. Serialize embedded migrations in one verified session holding the migration lock. Before DDL match applied versions, filenames and SQL checksums against history. Append higher versions only. Never edit history or run automatic down migrations.
* **Postconditions and interruptions.** Check owner, runtime roles, file order and named checks offline before connecting. Verify schema, privileges and constraints even on no-op releases. Failures name the check without exposing SQL or database errors. After interruption verify session and lock release, history and actual objects before resuming the identical package.

Version, checksum and transactional changes commit together. Nontransactional statements may survive unrecorded and repeat on retry. Inspect effects first, including concurrent index definition and validity. Repair unsafe partial changes before replay. Failed postconditions leave commits intact.

Missing applied checksums stop migration. Restore verified backups or reconstruct records under operator control from original release artifacts. Confirm versions and live objects before retry. Never infer historical checksums from incoming releases.

Rehearse a [rolling schema change](../decisions/011-postgres.md#rolling-schema-changes) on populated data. Hold a representative write open and verify later reads meet budgets while migration waits. Measure successful migration through commit under load separately. Lock wait limits exclude subsequent row updates.

Pause rollout on contention. Inspect waiting locks and blockers including idle transactions. Let blockers finish, then bound retries of the same release. Repeated attempts can delay new requests. Reschedule persistent contention. Verify postconditions and traffic before proceeding.

Choose the [Payments settlement mode](README.md#payments-settlement-mode) before initialization. Inventory requires the event-producing profile, compatible maintenance leaders and a relay. Verify a reservation decision through the subscriber before reopening intake.

Use the consolidated Payments baseline only for fresh databases. Preserve applied files and checksums. Port changes in new migrations. Fence executors capable of repeating authorized charges before handoff. Inspect open payments and preserve dispatch and polling deadlines.

Before exposing local invitation resends, migrate and verify application and worker grants. Preserve creation receipt and pending delivery readers. Rollback must allow recovery of accepted sends and completion of queued mail.

### Enabling signed deliveries

Fence incompatible executors including disputed payment writers. Disable restarts, revoke database access and terminate sessions. Isolate demo and test data, credentials and processes across releases. Verify provider account and settlement mode separately. Expose only signed payment intake externally. Keep local commands private.

Migrate additively and verify both runtime roles. Test retained projections and job kinds including cancelled, exhausted and completed jobs. Before new deliveries exercise worker restart and leader transfer. Verify first processing retains its polling deadline independently of dispatch rights.

Test deliveries and overlapping keys through the real proxy on every replica. Verify bytes, body limits, skew, privileges, history coverage, quotas and queue age. Retain recipient comparison keys through pending sends and replay. Verify database durability and failover before promising durable acknowledgements.

For rollback return retryable intake failures, drain with compatible readers and reconcile missed deliveries after reopening. Preserve receipts, evidence, conflicts, job history and migration checksums. Fence predecessors lacking format support, separate polling and dispatch, or provider isolation. Repair forward.

## Booking reservation lists

1. Before issuing new cursors deploy compatible readers and keys to every list-serving API replica and nowhere else. Append the new key after the issuer during rotation.
2. Move the new key first for issuance. Verify ingress preserves `Page-Size` and `Page-Token` and CORS permits both. Resume across replicas through ingress before enabling clients.
3. Disable clients before rolling back binary and configuration together. If the route stays available, preserve outstanding cursors or require restart. Saved reservations need no migration or conversion.

Rotate each [AES-GCM key with random nonces](https://pkg.go.dev/crypto/cipher#NewGCMWithRandomNonce) before it reaches 2³² encryptions across all replicas combined. Include tokens issued for lost responses and retries. Keep the old read key for at least 15 minutes after the last old token was issued, plus clock skew.

## Rollout, rollback, and forward repair

Test new routing probes against real operations under every role with existing and fresh connections. Keep healthy predecessors serving until replacements pass. Verify failover, poolers and supervisor timing in the target environment.

For probe-only rollback restore compatible binary and configuration together. Preserve schema history and queued obligations. Payment workers must honor stored polling deadlines and single charge authorization.

* **Expand first.** Add schema, deploy compatible readers including leaders and subscribers, verify coexistence, then enable writers. Retire schemas or decoders only after rollback, backlog, quarantine and restore windows close.
* **Rollback cutoff.** The previous digest and configuration must handle every field, receipt, job and event written since upgrade. The first incompatible write closes rollback.
* **Forward repair.** Once rollback is unsafe, fence or pause affected writers, preserve state and ledgers and ship a verified correction. Never edit receipts or queue history to force compatibility.

### Invitation resends

Only local mail (`jobs`) exposes resends, one team per process. Omitting `ResendDisabled` or setting `false` enables them. Set `true` to refuse new resends. Empty values, nulls and other non-booleans including strings block startup. Startup and readiness always require resend privileges. Readiness cannot confirm configuration.

1. Deploy compatible binaries with old YAML before replacing replicas with new settings. Older binaries reject even `false`.
2. With authorized creators and free quota verify one delivery and `202` in pilot team A. Expect `403` in closed team B without receipt, quota charge, delivery or job. B's creator may reuse that key after enablement.
3. During replacement an enabled replica may accept fresh keys or return `429 rate_limited` for exhausted quota. Closed replicas return `403` before quota checks. Neither refusal consumes key or quota. Verify all serving replicas, prevent old restarts and drain admitted requests before declaring closure.

Both replicas [recover a committed request](../building-a-service.md#recover-a-write-by-key) from shared storage. Authorized same-key replay returns original `202`, IDs and `Location` for the same invitation or `422` for another. Revoked membership or invitation access returns `403` without disclosing results or mismatches even after initial receipt misses. Stop automatic retries on `403` or `422`.

Public `403 forbidden` covers both access denial and closure. Check the operation's internal cause for `resend_disabled` versus `denied` or `replay_denied`.

Closure preserves initial mail and [accepted deliveries](README.md#mail-acceptance-and-duplicate-risk). Roll back only to compatible images and settings preserving policy. Restoring both old versions reopens admission. If closure must hold or incompatible writes began, retain compatible workers and repair forward.

Ship final behavior while accepting the field. Remove it from all configurations before dropping it from the strict schema. Retain receipt, template and job readers through recovery.

## Deployment approval boundary

Before promoting to production, the deployment owner independently verifies:

* Live identity provider configuration, token profiles, key rotation, and authorization mappings.
* Real TLS/mTLS PKI chains, SAN coverage, ingress behavior, secret mounts, and rotation procedures.
* Provisioned database, cache, and broker capacity, replication, retention margins, backup/restore rehearsals (RPO/RTO), and alert routing.
* Container CPU/memory budgets, derived `GOMEMLIMIT` headroom, termination grace periods above process drain budgets, and cluster DNS/THP settings ([Go runtime and container resources](README.md#go-runtime-and-container-resources)).
* Compatibility with the actual running predecessor binary and real external providers.

## Retiring a subscriber that buffered revisions

Before switching to independent events or latest snapshots, agree on the new contract with readers needing every publication. Stop old writers, pulls and dispatch. Even acknowledged deliveries can wait locally. Account for each waiting or disputed revision and required publication. Finish under old rules or record the owner's decision. Fence unresolved paths.

Use a separate database identity for a fresh snapshot consumer and establish its baseline from verified history or an authoritative snapshot. Check its state and permissions before switching traffic. Keep original receipts, publication bindings, jobs, decoders and credentials needed for controlled recovery through the last supported retry and restore. Retire obsolete streams, roles and storage only after that window closes.

Use template snapshots only for fresh installs. Preserve applied checksums and append changes. Before removing quarantine metadata archive evidence, retire dependent views and old writers, and verify capture and resolution grants separately. Restore restricted views and recheck migration without pending work. Once decisions skip revisions, sequential readers may fail to resume. Stop affected work and repair forward if rollback risks obligations.

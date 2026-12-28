# Backend handoff and releases

[Operations overview](README.md) · [ADR 007](../decisions/007-release.md) · [Independent restore](restore.md)

Backend owners deliver tested source, immutable build inputs, migrations, operating contracts and portable diagnostics. Infrastructure and release owners approve artifacts, provision dependencies, manage secrets and trust roots and run rollouts. Passing repository checks alone never authorizes production.

## Provenance and immutable identity

Authenticate packages before promotion. Stop for missing scope, verification failures or digest mismatches.

* **Provenance.** Record revision, executable target, toolchain versions, platform, verification evidence and dependency and vulnerability audits.
* **Artifacts.** Deploy verified platform-specific image digests. Never use mutable tags or unverified rebuilds. Externalize configuration, secrets and trust. Embed versioned SQL and schema checks in the immutable migrator.
* **Licensing.** Inventory linked modules, base layers and operated components per release. Preserve required notices and source access for covered components such as MPL-2.0 modules.

## Schema and database releases

1. **Prepare.** Lint DDL in CI. Check owner, runtime roles, file order and postconditions offline. Use dedicated one-shot migrator credentials. APIs and workers never issue DDL. Withhold initial runtime access until verified.
2. **Apply.** Serialize embedded migrations under one verified session lock. Match applied versions, filenames and SQL checksums before DDL. Append higher versions. Never rewrite history or automatically migrate down.
3. **Verify.** Check schema, privileges and constraints even without changes. Report failing check names without SQL or database errors. Failed postconditions preserve commits.

| Interruption | Recovery |
| --- | --- |
| Lost session | Confirm session and lock release. Inspect history and actual objects before resuming identical package |
| Partial execution | Version, checksum and transactional changes commit together. Nontransactional effects can repeat unrecorded. Check concurrent index definition and validity. Repair unsafe partial changes first |
| Missing applied checksums | Stop. Restore verified backups or reconstruct under operator control from original release artifacts. Confirm versions and objects. Never trust incoming checksums for history |
| Contention | Pause, inspect locks and blockers including idle transactions. Await release and bound retries of the same package to avoid delaying traffic. Reschedule persistent contention. Verify postconditions and traffic |

Rehearse a [rolling schema change](../decisions/011-postgres.md#rolling-schema-changes) on populated data. Hold a representative write open and verify later reads meet budgets while migration waits. Measure successful migration through commit separately under load. Lock waits exclude subsequent updates.

Choose the [Payments settlement mode](README.md#payments-settlement-mode) before initialization. Inventory requires the event-producing profile, compatible maintenance leaders and a relay. Verify a reservation decision through the subscriber before reopening intake.

Use the consolidated Payments baseline only for fresh databases. Preserve applied files and checksums. Port changes in new migrations. Fence executors capable of repeating authorized charges before handoff. Inspect open payments and preserve dispatch and polling deadlines.

Before exposing local invitation resends, migrate and verify application and worker grants. Preserve creation receipt and pending delivery readers. Rollback must allow recovery of accepted sends and completion of queued mail.

### Enabling signed deliveries

Fence incompatible executors including disputed payment writers. Disable restarts, revoke database access and terminate sessions. Isolate demo and test data, credentials and processes across releases. Verify provider account and settlement mode separately. Expose only signed payment intake externally. Keep local commands private.

Migrate additively. Verify every runtime role in the migration plan, including dedicated intake logins. Test retained projections and job kinds, including cancelled, exhausted and completed jobs. Rehearse worker restart and leader transfer before traffic. Check polling survives dispatch expiry and review cannot restart it.

Test deliveries and overlapping keys through the real proxy on every replica. Verify bytes, body limits, skew, privileges, history coverage, quotas and queue age. Retain recipient comparison keys through pending sends and replay. Verify database durability and failover before promising durable acknowledgements.

For rollback return retryable intake failures, drain with compatible readers and reconcile missed deliveries after reopening. Preserve receipts, evidence, conflicts, job history and migration checksums. Fence predecessors lacking format support, separate polling and dispatch, or provider isolation. Repair forward.

## Booking reservation lists

1. Before issuing new cursors deploy compatible readers and keys to every list-serving API replica and nowhere else. Append the new key after the issuer during rotation.
2. Move the new key first for issuance. Verify ingress preserves `Page-Size` and `Page-Token` and CORS permits both. Resume across replicas through ingress before enabling clients.
3. Disable clients before rolling back binary and configuration together. If the route stays available, preserve outstanding cursors or require restart. Saved reservations need no migration or conversion.

Rotate each [AES-GCM key with random nonces](https://pkg.go.dev/crypto/cipher#NewGCMWithRandomNonce) before it reaches 2³² encryptions across all replicas combined. Include tokens issued for lost responses and retries. Keep the old read key for at least 15 minutes after the last old token was issued, plus clock skew.

## Rollout, rollback, and forward repair

Test routing probes against real operations under every role with existing and fresh connections. Keep healthy predecessors until replacements pass. Verify failover, poolers and supervisor timing in deployment.

1. Expand schemas, deploy compatible readers including leaders and subscribers, verify coexistence, then enable writers. Retain old schemas and decoders through rollback, backlog, quarantine and restore windows.
2. Restore compatible digest and configuration together even for probe-only rollback. Preserve schema history and queued obligations. Honor stored payment polling deadlines and single charge authorization.
3. First incompatible field, receipt, job or event closes rollback. Fence writers, preserve state and ledgers and verify forward repair. Never edit receipts or queue history to force compatibility.

### Invitation resends

Local mail (`jobs`) serves one team per process. Omit `ResendDisabled` or use `false` to enable resends. Use `true` for closure. Empty, null, string or other non-boolean values block startup. Startup and readiness always require resend privileges. Readiness cannot confirm settings.

1. Roll compatible binaries with old YAML before updating settings. Old builds reject even `false`.
2. Test authorized creators with available quota. Pilot A returns `202` with one delivery. Closed B returns `403` without receipt, quota, delivery or job. Retry B's unused key after enablement.
3. Enabled replicas may still accept or return `429 rate_limited`. Closed replicas refuse before quota. Neither refusal consumes quota or keys. Verify all configurations, prevent old restarts and drain admitted requests before declaring closure.

Both replicas [recover a committed request](../building-a-service.md#recover-a-write-by-key). Matching authorized replay returns original `202`, IDs and `Location`. Different invitations return `422`. Revocation of membership or access hides results and conflicts behind `403` even after initial receipt misses. Stop retries on `403` or `422`. Distinguish public `403 forbidden` internally by `resend_disabled`, `denied` or `replay_denied`.

Closure preserves initial mail and [accepted deliveries](README.md#mail-acceptance-and-duplicate-risk). Restoring old image and settings reopens admission. Preserve policy on rollback. Keep compatible workers and repair forward for mandatory closure or incompatible writes. Ship final behavior before removing the field from configurations, then strict schema. Retain receipt, template and job readers through recovery.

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

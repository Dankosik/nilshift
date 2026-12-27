# Backend handoff and releases

[Operations overview](README.md) · [ADR 007](../decisions/007-release.md) · [Independent restore](restore.md)

The backend owner delivers tested source, immutable container build inputs, schema migration packages, operating contracts, and portable diagnostics. The infrastructure and release owners approve artifacts, provision dependencies, manage secrets and trust roots, and execute rollouts. Passing repository checks never authorizes production deployment on its own.

## Provenance and immutable identity

Authenticate every release package before promotion and halt on missing scope, failed verification, or digest mismatches:

* **Provenance:** Source revision, built executable target, toolchain versions, target platform, verification run evidence, and dependency/vulnerability audit results.
* **Immutable artifacts:** Deploy by verified platform-specific image digest—never mutable tags or unverified rebuilds. Keep configuration, secrets, and trust material external to container images, while versioned SQL migrations and schema verification checks travel embedded inside the immutable migrator binary.
* **Licensing and notices:** Inventory every linked module, base image layer, and operated component per release; retain required license notices and corresponding source access for covered components (such as MPL-2.0 modules).

## Schema and database releases

* **Separate out-of-band migrator:** Run migrations through a dedicated one-shot migrator binary with explicit migrator credentials—never run DDL from serving APIs or workers, and withhold runtime database access on fresh installations until initial migrations and postconditions pass.
* **Serialized append-only history:** Lint migration DDL statically in CI and execute embedded release migrations serially under one verified session holding the migration lock. Verify applied migration versions, filenames, and SQL checksums against persisted history before running any DDL, and preserve applied history immutably—append higher versions rather than editing history or running automatic down migrations.
* **Postconditions and interruption recovery:** Verify schema, privilege, and constraint postconditions on every release (including no-op runs). After an interruption, confirm the prior session and lock are clear. Check both the migration history and the actual objects before resuming the identical package.

The version and checksum commit together. Transactional changes share that commit. Nontransactional statements can survive without either record and will run again on retry. Inspect their effects first, including the definition and validity of any concurrent index. Repair partial changes before replay if repeating them would be unsafe. A failure during postcondition checks leaves committed migrations in place.

The migrator stops if an applied version lacks a checksum. For older installations or damaged history, restore the missing records from a verified backup or reconstruct them under operator control from the original release artifacts. Confirm the applied versions and live objects before retrying. Never infer historical checksums from the incoming release.

For a [rolling schema change](../decisions/011-postgres.md#rolling-schema-changes), rehearse on a populated copy. Hold a representative write open and check that later application reads can still finish within budget while the migrator waits. Separately measure the successful migration through commit under load. A short lock wait does not limit the time spent updating rows after acquisition.

On contention, pause the rollout. Inspect waiting locks and blocking sessions, including idle transactions. Let blockers finish and retry the same release with a bounded retry budget. Repeated attempts can queue new requests behind the migrator. If contention persists, choose a quieter window. Confirm postconditions and application traffic before advancing.

Before upgrading an unmarked Payments database, have the release owner [declare the settlement mode](README.md#payments-settlement-mode). Fence older executors that can claim work without checking it. Inventory requires the event-producing profile, compatible maintenance leaders and a relay. Verify a reservation decision through the subscriber before reopening intake.

For local invitation mail, apply the resend migration and verify application and worker grants before exposing the extra operation. Keep readers for existing creation receipts and pending deliveries. A rollback must still let callers recover accepted sends and workers finish queued mail.

For the [two-stage polling rollout](README.md#upgrading-payment-polling), build separate immutable artifacts with the usual container target argument. The local profile uses `./examples/payments/cmd/bridge-worker` then `./examples/payments/cmd/worker`. The events profile uses `./examples/payments/events/cmd/bridge-worker` then `./examples/payments/events/cmd/worker`. Use the same mounted worker configuration for both stages. Retain the bridge digest as the rollback target.

The Payments integration job checks out the dispatch-only release and builds both generations alongside the bridge with a controlled gateway. For the same full rehearsal locally, set `PAYMENTS_PREVIOUS_ROOT` to the absolute Payments service directory of that checkout. Without that source the test exercises the bridge, the independent worker and rollback on the expanded schema.

### Enabling signed deliveries

Fence incompatible executors first, including any writer that can settle a disputed payment. Disable restarts, remove their database access and end old sessions. Isolate demo and test payment data, credentials and processes across every release. Verify the provider account and settlement mode separately. Only the signed payment operation belongs on the external listener. Keep local payment commands private.

Apply additive migrations and verify both runtime roles. Test readers against retained projections and job kinds, including cancelled, exhausted and completed jobs. Exercise worker restart and maintenance leadership transfer before admitting a new delivery. Check that the first processing observation keeps its original polling deadline independently of dispatch permission.

Verify test deliveries and overlapping endpoint keys on every replica through the actual proxy. Check byte preservation, body limits, clock skew, account privileges, history coverage, quotas and queue age. Keep recipient comparison keys available across pending sends and the replay window. Confirm the database durability and failover policy before promising acknowledgement durability.

To roll back, stop intake with a retryable failure, drain accepted work with compatible readers and reconcile missed deliveries after reopening. Keep receipts, evidence, conflicts, job history and migration checksums. A predecessor that cannot read those formats, separate polling from dispatch or enforce provider isolation is ineligible. Leave incompatible processes fenced and repair forward.

## Booking reservation lists

1. Deploy readers for the new cursor format and keys to every API replica before issuing any new tokens. Give cursor keys only to APIs serving the list. During rotation, add the new key after the current issuing key on every replica.
2. Put the new key first to issue tokens. Verify that ingress preserves `Page-Size` and `Page-Token` and that CORS permits both request headers for cross-origin clients. Resume a list across replicas through that path before enabling clients.
3. To roll back the route, disable client use first, then restore a compatible binary and configuration together. If the route stays available, preserve outstanding cursors or require clients to restart the list. Pagination needs no migration or conversion of saved reservations.

Rotate each [AES-GCM key with random nonces](https://pkg.go.dev/crypto/cipher#NewGCMWithRandomNonce) before it reaches 2³² encryptions across all replicas combined. Include tokens issued for lost responses and retries. Keep the old read key for at least 15 minutes after the last old token was issued, plus clock skew.

## Rollout, rollback, and forward repair

Before routing by a new probe, compare its result with real operations under each runtime role. Exercise both existing sessions and fresh connections. Keep healthy predecessors serving until the replacement passes. Verify failover, pooler behavior and supervisor timing in the target environment.

For a probe-only release, restore the compatible binary and its configuration together. Leave schema history and queued obligations intact. Check the [payment polling upgrade](README.md#upgrading-payment-polling) before restoring a worker. Once independent polling deadlines exist, a worker that uses the dispatch deadline for inquiries is ineligible even if it can read the table.

* **Expand-contract order:** Apply additive schema changes first, deploy compatible readers (including maintenance leaders and subscribers) next, enable new writers only after coexistence is verified, and contract old schemas or decoders only after rollback, backlog, quarantine, and restore windows close.
* **Rollback cutoff:** Rolling back to a prior binary digest and configuration is safe only while the predecessor can still read and process every stored field, receipt, job, and event written since upgrade. The first incompatible write closes the rollback window.
* **Forward repair:** Once rollback is unsafe, fence or pause affected writers, preserve all durable state and ledgers, and ship a verified forward corrective release. Never edit receipts or queue history manually to force compatibility.

### Invitation resends

Only the local mail (`jobs`) API exposes resends. Each process serves one team. Omitting `ResendDisabled` or setting it to `false` keeps resends enabled. Set it to `true` to refuse new resends. Empty values, nulls, strings and other non-booleans fail startup. Even with resends closed, startup and readiness require resend privileges. Readiness alone cannot confirm the setting.

1. Deploy binaries that understand the setting with the old YAML first. Older binaries reject the field even when set to `false`. Then replace replicas with the intended configuration.
2. With authorized creators and free quota, verify one new delivery and `202` in pilot team A and `403` in closed team B. The refusal leaves no receipt, quota charge, delivery or job. After enabling B, its creator can submit the unused key again.
3. During replacement within one team, an older enabled replica can still accept a fresh key or return `429 rate_limited` if quota is exhausted. A closed replica returns `403` before checking quota. Neither refusal consumes the key or quota. Before declaring closure, verify the setting on every serving replica, prevent old replicas from restarting and drain admitted requests.

Both replicas [recover a committed request](../building-a-service.md#recover-a-write-by-key) from the shared database. With current access, the same key returns the original `202`, IDs and `Location` for the same invitation or `422` for a different one. Revoked membership or access to the saved invitation gives `403` without revealing the result or mismatch, even after an initial receipt miss. Stop automatic retries on `403` or `422`.

Public `403 forbidden` covers both access denial and closure. Check the operation's internal cause for `resend_disabled` versus `denied` or `replay_denied`.

Closing admission leaves first emails and [accepted deliveries](README.md#mail-acceptance-and-duplicate-risk) running. Roll back only to a compatible image and configuration that preserve the required policy. Restoring the old image with the old file reopens admission. If closure must hold or incompatible writes have begun, keep compatible workers and repair forward.

To retire the setting, ship the final behavior while still accepting the field. Remove it from all configurations before dropping it from the strict schema. Retain readers for saved receipts, templates and jobs throughout recovery.

## Deployment approval boundary

Before promoting to production, the deployment owner independently verifies:

* Live identity provider configuration, token profiles, key rotation, and authorization mappings.
* Real TLS/mTLS PKI chains, SAN coverage, ingress behavior, secret mounts, and rotation procedures.
* Provisioned database, cache, and broker capacity, replication, retention margins, backup/restore rehearsals (RPO/RTO), and alert routing.
* Container CPU/memory budgets, derived `GOMEMLIMIT` headroom, termination grace periods above process drain budgets, and cluster DNS/THP settings ([Go runtime and container resources](README.md#go-runtime-and-container-resources)).
* Compatibility with the actual running predecessor binary and real external providers.

## Retiring a subscriber that buffered revisions

Before switching to independent events or latest snapshots, identify readers that require every intermediate publication. Agree on the new contract with them and stop old writers, pulls and dispatch. An acknowledged delivery may still be waiting locally. Account for each waiting or disputed revision and its required publication. Complete it under the old rules or record an explicit owner decision. Keep unresolved paths fenced.

Use a separate database identity for a fresh snapshot consumer and establish its baseline from verified history or an authoritative snapshot. Check its state and permissions before switching traffic. Keep original receipts, publication bindings, jobs, decoders and credentials needed for controlled recovery through the last supported retry and restore. Retire obsolete streams, roles and storage only after that window closes.

Template snapshots are for fresh installs. Existing products preserve applied migration checksums and append changes. Before removing quarantine metadata, archive required evidence, retire dependent diagnostic views and old writers, and verify grants for capture and resolution separately. Restore the restricted views and check the migration again with no work pending. Once new decisions can skip revisions, an older sequential reader may no longer be able to resume. Stop affected work and repair forward if rollback would lose an obligation.

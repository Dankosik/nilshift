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

Rehearse a [rolling schema change](../decisions/011-postgres.md#rolling-schema-changes) on data written by the previous release. Run the new migrator against that database. A repeat of the old binary checks only its own plan. Verify required and excess grants with the new plan, then check actual reads, writes and recovery under the restricted runtime roles. [Readiness](../decisions/012-runtime.md#host-ownership) alone cannot detect every excess privilege.

Hold a representative write open and verify later reads meet budgets while migration waits. Measure successful migration through commit separately under load. Lock waits exclude subsequent updates.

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

For each changed rule, identify the first decision or external action each predecessor could mishandle. Before rollout, verify you can find every affected decision in a given period, including completed work, recover its original terms and compare the expected effect with the actual outcome.

A scheduled restriction can close rollback when it takes effect, even without a new write. Stop admitting affected reads early enough to finish or abort active transfers before the cutoff. At the last endpoint or proxy you control, verify that no restricted data leaves at or after the cutoff, including buffered responses.

**Test old clients separately from old servers.** Keep an original request, reply and pending job. Through each proposed server, use the old client to [recover the decision](../decisions/004-contracts.md#client-recovery) after a later edit. Check the original status and body, the replay indication and the same job ID, queue and arguments. Read current state separately. Revoke access and verify that both exact and changed retries hide the decision, even after restart. If a predecessor violates the new rule, retire it before activation and serve supported clients on a compatible replacement.

In isolation, run old backlog through the replacement and new work through the actual predecessor. Check permission to finish pending work separately from permission to accept new work. Repeat the same request or delivery. Check the business effect even after a successful response, acknowledgement or completed job.

1. **Keep the new operation closed.** If deploying a writer enables it, pause affected intake first. Where versions cannot overlap, stop and drain old executors and prevent restarts before migration. Otherwise keep healthy predecessors until replacements pass.
2. **Upgrade readers first.** Expand schemas and grants. Deploy compatible readers, workers, relays, subscribers and potential leaders. Verify backlog and recovery under each role. Test routing probes against real operations on existing and fresh connections. Check failover, poolers and supervisor timing.
3. **Replace writers and drain old requests.** Verify the build and settings on every replica. Exclude incompatible processes from traffic, claims, leadership and restart. Only then enable the change and follow the first new decision through its final effect.
4. **On mismatch or missing evidence**, close the affected path and fence unsafe processing. Verify fresh requests are refused without creating obligations. Preserve authorized replay and compatible processing where safe, as when [pausing exports](restore.md#pause-new-exports-during-a-rollout). Account for decisions from the last verified good state through the last possible commit or send, including completed work.

| Example | When to exclude the predecessor | How to reconcile |
| --- | --- | --- |
| Promotional credits | The first promotional sale commits the obligation before publication. Disabling the campaign cannot make old consumers safe for that event. | Trace the sale to its original publication. Match the event ID and digest to the subscriber inbox. Check the member credit by sale ID against the terms in the event. Redelivery skips recalculation. |
| Shipment returns | The first accepted return rules out old workers, even while its job waits. | Find the job by notice ID and the ledger by shipment ID. Verify terminal return and one offsetting debit to the original courier for an existing bonus, or no bonus if the return won. Repeating a notice cannot reopen a completed job. |
| SMTP to Resend | Drain SMTP workers and retire relay access before migration. On failure keep senders stopped. Never fall back to SMTP. A Resend key cannot deduplicate a possible SMTP submission. | Verify complete job and relay history by delivery ID before dispatch. Preserve final receipts. Transfer only eligible mail with one untouched runnable job and no attempt evidence. Hold uncertain deliveries even with zero recorded attempts. |

**Before rollback**, block every path that could create incompatible obligations or external effects. Keep those paths closed through rollback. Drain admitted requests, claimed jobs and in-flight calls, then check committed decisions, queued work and provider records. Account for lost replies.

**Decide separately for each role.** Disabling a promotion may allow an old writer to return while promotional events still require the new consumer.

* **Before the boundary**, restore the previous digest and configuration together only if they work with current grants, preserve admission policy and honor all retained obligations.
* **If the role's boundary was crossed or you cannot rule it out**, keep that build fenced. Reconcile and repair forward. Verify corrected effects and replay before reopening.

Preserve schema history, decoders and evidence through backlog, retry, rollback, quarantine and [restore](restore.md) windows. Never edit receipts or queue history to force compatibility. Honor stored payment polling deadlines and single charge authorization.

### Invitation resends

Before enabling local mail, verify resend privileges on every replica. An authorized request with available quota must return `202` and queue one delivery. A quota refusal returns `429` and leaves the request key available.

[Recover the same request](../building-a-service.md#recover-a-write-by-key) on another replica. Verify the original IDs and `Location` without a second delivery. Reusing the key for another invitation returns `422`. Revoked access must hide both results and conflicts behind `403`. Stop retries on either refusal. Preserve [accepted deliveries](README.md#mail-acceptance-and-duplicate-risk) through rollback.

For a historical rehearsal, point `NILSHIFT_INVITATIONS_PREVIOUS` at a trusted, unpacked previous source tree before running the Invitations adoption checks. Verify the predecessor's binary digests against the intended release. With no previous tree the check compares the current repository with an independent product copy. That establishes portability only. Keep the scoped key, receipt, delivery and job linked across both migrations, replay and worker handoff. Check the original job finishes while admission is closed. Test the reverse handoff only for a predecessor that still enforces the required permissions.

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

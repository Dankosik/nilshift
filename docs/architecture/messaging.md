# Messaging and durable delivery

[Architecture](README.md) · [ADR 005](../decisions/005-delivery-profile.md) · [Operations](../operations/README.md) · [Independent restore](../operations/restore.md)

Choose the smallest sufficient delivery mechanism. Never import peers' internals, access their tables or link unused brokers.

## Choose one local promise at a time

| Promise | Mechanism | Requires |
| --- | --- | --- |
| Skippable poll | Timer after completion | Process |
| Repeatable maintenance | River scan or external scheduler | Existing store |
| Durable or delayed work | Local transactional River job | PostgreSQL |
| Every period | Completion per business key and period plus catch-up scan | PostgreSQL |
| Required event | Outbox job committed with state | PostgreSQL plus JetStream for the relay |
| Independent reaction | Durable pull and transactional inbox | JetStream and subscriber PostgreSQL |
| Mandatory follow-up | Enqueue inside inbox transaction | Subscriber River and relay if publishing |

```mermaid
flowchart LR
    Client --> API["Producer API"]
    subgraph Producer["Producer boundary"]
        API --> PDB[(Owner PostgreSQL: state + receipts + jobs)]
        PDB --> LocalWorker["Local job worker"]
        PDB --> Relay["Outbox relay"]
    end
    Relay -->|Immutable event + PubAck| Stream[(JetStream limits stream)]
    Stream --> Sub["Subscriber durable pull"]
    subgraph Consumer["Subscriber boundary"]
        Sub --> CDB[(Subscriber PostgreSQL: inbox + effects + quarantine)]
    end
```

## Starting a worker

Share one plan per database profile. Register it before or after local handlers. Matching declarations and handlers describe one job. Set one concurrency limit per process queue and one schedule per periodic kind. Freeze the registry during execution.

* **Leaders** need retained kind, argument and alias decoders plus periodic enqueue rights. Pollers need every handler for their queues. Check River configuration before connecting. Test potential leaders on empty and restored schemas. Startup cannot detect universally omitted future kinds.
* **Startup.** Validate settings and prepare credentials before PostgreSQL. Under one deadline check grants, assemble and start River. Relays check worker role before connecting to brokers. Keep startup context out of handlers.
* **Ownership.** Register access checks and cleanup at assembly. Borrowers close their clients but leave pools to callers. The default drain allows a full attempt for workers that need confirmation, then the longest required confirmation or delivery update. Reject overrides that leave too little time after soft stop. Budget cleanup separately. On drain expiry keep dependencies until exit.
* **Local writes.** Lock current attempt and commit short changes with job completion. After lost replies release the connection before checking both records. Inconclusive reads preserve uncertainty. Define separate ownership and reconciliation for long or external work.
* **Recovered work.** River can report a result after a replacement claims the same job. Local job registration, exports, mail and outbox relays require a database guard that matches each worker report to the running attempt. When custom workers commit a local change with job completion, register the attempt guard and confirmation reserve together. Install the guard before upgrading workers and drain older workers before relying on recovery. Rolling back workers loses this protection.

## Scheduling and downtime

* **Maintenance.** River keeps schedules in leader memory. Include relays in the shared plan. Only assigned workers poll. Leadership triggers fresh scans. Pending scans coalesce and ticks can vanish. Prune expired sessions in batches and revisit locked rows. External schedulers also need deadlines.
* **Deadline.** Save delayed jobs with state. Check current status, revision and expiry at execution. Each draft extension atomically schedules a successor so stale checks can finish harmlessly.
* **Every period.** Define calendar and first obligation. Scan missing completions in bounded batches through downtime gaps. Commit each effect or follow-up with a unique business key and period.

## Distinct identities

| Identity | Stability rule |
| --- | --- |
| Idempotency key | One authorized intent across retries and uncertain commits |
| Entity ID | One record across edits and events |
| Event ID | One UUIDv7 per occurrence through retry, redelivery and redrive |
| Job / attempt | Stable queue row, new attempt per claim |
| Stream generation and sequence | Physical position may change on republication, recreation or restore. Never sufficient business identity |
| Logical consumer | One effect across compatible releases and recovery. Renaming resets subscription history |
| Provider key or reference | One remote effect through safe retries and inquiries until reconciliation |
| Trace / causation | Retries may link fresh traces. Causation identifies the triggering event |

## Publication policy

Commit one Protobuf envelope per occurrence. Its versioned subject identifies the contract and must match the broker subject. Include event and entity IDs, time, optional revision and causation and original payload. Standard routes fix destination and allocate IDs at recording. Explicitly encode existing IDs in the same format.

A separate River relay publishes under its own subject permissions and credentials. Deduplicate by event ID. Verify destination, contract and product evidence before sending.

* **Informational.** Invitations checks route and invitation ID. Another job with the same valid content also passes. This check cannot prove post-restore continuity. Pause until original commands and downstream effects reconcile.
* **Authoritative.** Orders and Payments bind event ID, job ID, full envelope digest and any variable destination to the decision. Verify permitted stream and reject replacement jobs even with identical bytes. Payments also compares decoded outcomes with recorded facts.

Stop invalid or unsupported contracts. Retain missing or contradictory evidence cases for investigation. Distinguish temporary read errors and bound retries. Cancellation prevents sending only before dispatch. Retry lost replies under original identity and bytes. Require intended stream ACK with positive sequence.

## Verify delivery before enabling writers

After provisioning or changes, inspect effective streams and durables as administrator. Run shared checks against expected stream, filter, durable name and subscriber budget. Subscribers recheck at bind. Neither runtime role needs administration.

Stop subscribers before changing delivery limits, filters or payload delivery settings. Bind them again before resuming traffic. Running subscribers retain the pull size and retry limit from startup.

Use file-backed limits streams with publish ACKs and no input subject transforms. Require a finite message maximum that leaves room for the subject and acknowledgement address under both pull and broker request caps. The configuration check reserves space for the subject, stream, durable and full-width delivery counters. Allow additional room for broker-specific routing metadata.

Set storage, retention, discard, replication and retry limits from recovery requirements. Send the largest supported payload with full subject and headers as relay. Verify commits as each required subscriber. Retest retained messages after limit reductions. Configuration and connectivity alone cannot prove delivery.

## Core delivery invariants

* **Transaction.** Authorize, check receipts and perform external reads first. Recheck mutable permissions in SQL. Commit state, receipt and job or outbox together. Keep network calls outside.
* **Bytes.** Store stream, ID and once-encoded envelope in the job. Always send original bytes. Reserialization can change them. Hash the entire envelope. Any changed field under one ID conflicts.
* **Tracing.** Transport headers belong to attempts. Carry initiating trace in job metadata, ignore malformed traces and derive outgoing context from the active attempt.
* **Isolation.** Keep APIs free of broker clients and credentials, local workers free of broker access and DDL in release commands. Disable automatic finalized-job deletion on all leaders.
* **Inbox.** Atomically commit `(logical consumer, event ID)`, effect and required jobs before ACK. Re-acknowledge identical copies without repeating work. Quarantine conflicts and preserve winners.
* **Reconciliation.** Reuse the subscriber's verification in a read-only transaction to compare a retained delivery with its receipt and durable effect. The verifier must have no side effects. A successful comparison neither applies work nor closes quarantine.
* **Providers.** To avoid effects surviving rollback, commit intent, stable key and job first. Call externally and save the reference. Commit verified outcome and follow-ups together. On reply loss hold dependent state and inquire by original reference.

## Ordering and mixed-release evolution

Concurrency, retries and recovery can reorder revisions. Choose by required facts.

* **Append-only.** Apply each verified occurrence once. Independent increments commute with stable IDs. Compare sums with authoritative totals or history for completeness.
* **Latest state.** Accept complete snapshots conditionally by version. Record receipts for older arrivals without updating state. Projection compares original payload independently of occurrence ID and time. Reject contradictions at current revision or changed products on newer snapshots. Skip intermediate history and per-revision publication.
* **Sequential.** Enforce transitions transactionally. Recover gaps from authoritative history and define what can proceed meanwhile. Serial delivery cannot repair reversed publication. Subscribers supply no gap buffer or catch-up.

For a [cached display](../decisions/008-cache.md) commit projection and receipt together. ACK independently and let copies expire. For a required revision bypass sharing and caching. Verify subscriber progress or query the owner.

Expand schemas, then deploy subscribers and leaders reading both formats before new writers. Retain decoders through backlog, rollback, quarantine and restore windows.

## Quarantine, lost final delivery, and transactional redrive

* **Retry.** Log temporary failures and uncertain commits separately. Leave both unacknowledged. JetStream starts timing at delivery. Allow the full handler and commit budget. Lost ACKs can redeliver committed work.
* **Quarantine.** When storage permits save invalid, unsupported, conflicting or exhausted deliveries before terminal signalling. Preserve subject, complete bytes and reason per consumer, stream, generation and sequence. Recapture must match and cannot reopen cases. Terminal signals cannot prove receipt.
* **Final loss.** Crash or uncertainty may leave neither receipt nor case. Compare producer obligations, stream history, receipts and open cases. Counters and advisories cannot prove completion. Supply verified originals and historical coordinates to the affected handler. Capture checks contract and receipt and returns open case identity without authorizing replay. Verify decisions behind existing receipts.
* **Redrive.** Lock the open case, check the original and reuse the decoder and receipt election. Only winners apply effects. Verify identity, receipt and registered evidence (runnable pending mail or matching reservation decision) before atomic closure. The transaction owner must roll back on any error. Callers that need to keep other work can isolate the replay in a savepoint and roll back to it on failure.
* **Discard.** Closes only manual replay. Guard permanent prohibitions in product state against live deliveries. Resolve divergent histories through [independent restore](../operations/restore.md) before replay.

Use durable explicit-ACK pull consumers with full retained history, one matching filter, no priority groups and no inactivity expiry. Pull one complete message at a time. Set pull expiry to cover the subscriber’s wait. Bound fleet pending messages and deliveries. If using backoff, fit steps within the delivery limit, match the first to ACK wait and budget full processing on each attempt. Check deployment settings before changing durables on binding errors.

## Capacity, retention, and lifecycle

* **Catch-up.** Backlog drains only when distinct useful completions `μ` exceed arrivals `λ` (`μ > λ`). Size pools across overlapping replicas, workers, surge and migrations. Under saturation reject new obligations after receipt lookup to preserve authorized replay. [Request admission](../building-a-service.md#choose-what-to-limit) can delay lookup.
* **Shutdown.** Withdraw readiness. Stop admission and pulls together. Join work within budget, escalating to cooperative cancellation on expiry. Drain broker connections, flush telemetry and close pools last. Before permanent retirement fence writers and verify no unresolved jobs or open cases across active retention windows.

### When can evidence expire?

**Sum delays per path, then take the latest absolute deadline.** Include skew, in-flight commits, outages, publication retries, subscriber backlog, investigation and redrive. Each permitted restore can revive work. Include recovery time, remaining delivery and further restores. Unbounded paths preclude automatic age-based deletion.

| Evidence | Retain through |
| --- | --- |
| Receipt, result and intent comparison | Last permitted retry including offline clients and in-flight requests. Reauthorize replay |
| Jobs | Preserve cancelled and discarded jobs. Require approved cutoffs for completed work |
| Publication, binding and ACK | Every subscriber's recovery horizon. ACK proves acceptance only. Digests cannot reconstruct bytes |
| Stream | Slowest subscriber, missed final deliveries, investigation and capture. Check age, bytes, message count and discard independently of deduplication |
| Inbox identity and comparison | Last duplicate including lost ACKs, redrives and restores |
| Quarantine originals | Resolution and investigation |
| Provider reference, parameters and decision | Reconciliation. Retry uncertainty only under identical key and parameters within guaranteed protection. Restore never renews it |

Only local Invitations mail supports resend. Require creator read, invite and invitation access. Commit a fresh resend slot, delivery and receipt together. Replay spends no slot. Workers recheck invitation before preparation and preserve delivery identity.

Receipts alone link keys to Invitations decisions. Loss permits duplicate creation or mail. Expire only with durable uniqueness or explicit acceptance of fresh execution after a published window. Reject expired keys using scoped markers or verifiable expiry. Reconcile after expiry or on uncertainty.

Cover receipts, quarantine and backups in access and erasure policies. Minimize personal data and shorten replay if evidence cannot be retained. Retain intent, reply, job and event decoders through final recovery, including quarantine and backups even after queues empty.

## Non-promises

No cross-store exactly-once, global ordering, exact scheduling, infinite retention, automatic convergence after independent restores or rollback after incompatible writes. Timeouts cannot establish commit, publication or provider outcomes.

# Messaging and durable delivery

[Architecture](README.md) · [ADR 005](../decisions/005-delivery-profile.md) · [Operations](../operations/README.md) · [Independent restore](../operations/restore.md)

Use the smallest delivery mechanism that enforces the required business promise. Services never import one another's internals, read each other's tables, or inherit broker dependencies they do not use.

## Choose one local promise at a time

| Need | Mechanism | Required infrastructure |
| --- | --- | --- |
| Harmless periodic poll where missed ticks do not matter | In-process post-completion timer loop | Process only |
| Repeatable maintenance over current state | River periodic scan or an external scheduler | Existing store |
| Durable local background task or delayed deadline | Transactional job queue (River) in the owning service's database | PostgreSQL |
| Mandatory work for every elapsed period | Durable completion record per business key and period, with catch-up scans | PostgreSQL |
| Required cross-service event after a write | Transactional outbox job committed with state, published by a separate relay | API: PostgreSQL; relay: PostgreSQL + JetStream |
| Independent cross-service reaction | Durable pull subscription + transactional inbox ledger | JetStream + subscriber PostgreSQL |
| Mandatory downstream follow-up from a consumer | Enqueue next job or outbox obligation inside the inbox effect transaction | Add River (+ relay if publishing) in the subscriber |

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

Give each database profile one shared description of its job kinds, queues and schedules. Each process can declare the plan before or after registering its local handlers. A matching declaration and handler describe one job. Each queue has one concurrency limit per process, and each scheduled kind has one schedule. Treat the assembled registry as immutable during execution.

Every leader needs retained argument and alias decoders and periodic enqueue rights. Pollers need every handler for their queue. Validate the plan against River configuration before connecting. Test each potential leader on empty and restored schemas. Startup cannot detect future kinds omitted by all processes.

Validate settings and prepare credentials before PostgreSQL. Under one startup deadline check application grants, assemble the registry and start River. Relays check worker role before broker connection. Never pass startup context to handlers. Register required access checks and cleanup at assembly. Borrowers release clients they open and leave pools to callers. Conflicting shutdown budgets prevent startup. Include soft stop in drain and allow separate cleanup time. On drain expiry keep dependencies open until exit.

For short local changes, lock the current attempt and commit the business change and job completion together. If the commit reply is lost, release the connection before checking the completed attempt and the product's durable evidence. An inconclusive read leaves the outcome uncertain. Longer operations and external effects need their own rules for ownership and reconciliation.

## Scheduling and downtime

* **Repeatable maintenance.** River schedules live in leader memory. Share one schedule and enqueue rights across all eligible schema leaders including relays. Only assigned workers poll. Leadership changes trigger scans. Outstanding scans coalesce and ticks can disappear. Prune expired browser sessions in batches and retry locked rows next pass. Without River use an external scheduler with bounded deadline.
* **One deadline.** Commit a delayed job with the business change. On execution check the current status, revision and deadline. Extending a draft schedules a successor in the same transaction so the old job can safely finish without expiring the draft.
* **Every period.** The product defines the calendar and the first period owed. On each scan find due periods without a completion record, including those missed during downtime. Commit each effect or durable follow-up with a unique record for that business key and period. Bound the batch and continue on subsequent scans.

## Distinct identities

Keep operational identities separate so retries, redeliveries, and repairs never conflate distinct facts:

| Identity | Scope | Stability rule |
| --- | --- | --- |
| Idempotency key | One caller intent within an authorized operation | Reused across retries and uncertain commits; never reused for different intent. |
| Business entity ID | One domain record | Stable across edits and multiple emitted events. |
| Event ID | One accepted domain occurrence | Allocated once (UUIDv7) and preserved verbatim across retries, redeliveries, and redrives. |
| Job ID / attempt | Queue row vs. single execution | Job ID stays stable across retries; attempt changes on every claim. |
| Stream sequence & generation | Physical position in one broker stream generation | May change on republication, stream recreation, or restore; never used alone as business identity. |
| Logical consumer | One subscriber's business effect | Stable across compatible releases and recovery; renaming opens a new subscription history. |
| External provider key / ref | One remote side effect (payment, email) | Reused across safe retries and inquiries until reconciled. |
| Trace ID / causation ID | Diagnostic correlation vs. causal link | Trace ID may change across retries (linked via span links); causation ID points to the causing event ID. |

## Publication policy

Commit one Protobuf envelope per occurrence. Its versioned subject matches the broker subject and identifies the contract. Include event and entity IDs, occurrence time, optional revision and causal link, and original payload. Credentials and subject permissions establish publisher authority. Relays deduplicate at the broker by event ID.

Run the relay as a River worker with its own broker credentials. Every relay must validate the destination and contract before sending. The service decides what additional evidence is required.

* **Informational events.** Invitations checks the configured route and the invitation identity in the payload. This detects a mismatched message but cannot establish that the sending decision survived a restore. Pause publication until the owner reconciles original commands and downstream effects.
* **Authoritative events.** Orders and Payments store event ID, job ID and full serialized event digest with each decision. Verify reference and permitted stream before sending. Reject replacement jobs even with identical bytes. Payments also matches decoded outcomes against facts. Store the chosen destination for multi-stream contracts.

Missing or contradictory evidence stops publication and retains jobs for investigation. Bound retries on read failure. Cancellation prevents dispatch only before sending. After lost replies retry the original job with unchanged bytes and identity. Require intended stream acknowledgement with positive sequence for success.

Standard routes pair a typed contract with one destination and assign IDs at recording. For existing IDs use explicit encoding and transactional recording with the same envelope format. Decode retained payloads for comparison but send original bytes. Stop invalid or unsupported contracts. Custom verifiers must distinguish missing or contradictory evidence from storage outages.

## Verify delivery before enabling writers

Use the provisioning identity to inspect the effective stream and durable consumer after creation or a configuration change. Pass both to the shared delivery check with the expected stream, filter, durable name and subscriber time budget. Runtime subscribers check their own consumer settings at bind time. Publishers and subscribers need no stream administration rights.

Use file-backed limits streams with publish acknowledgements and finite message sizes. Deployment rejects maxima reaching either local pull budget or broker request cap. Allow for metadata. Send the largest supported message through the actual route with full headers and subject. Configuration alone cannot prove fit, routing, permissions or compatibility of retained messages after reductions.

Set the storage and retention limits, discard policy, replication and retry horizons from the product's recovery promise. Test a publication under the relay identity and a committed effect under each required subscriber identity before enabling traffic. Connection readiness alone does not establish that delivery works.

## Core delivery invariants

* **Keep external calls outside database transactions.** Perform initial authorization, receipt lookup and external reads before opening the write transaction. Recheck mutable permissions in the owning database inside the transaction. Commit business state, idempotency receipt and durable job or outbox record atomically. Publish to the broker and call external providers outside SQL transactions.
* **Immutable publication bytes.** Serialize once in the deciding transaction. Store the target stream, event ID and original envelope in the job. Always send those bytes, including after a lost acknowledgement. Protobuf reserialization can change the bytes even when fields compare equal.
* **Publication identity.** Hash the complete original envelope. A change to the subject, occurrence time, entity, revision, causal link or payload under the same ID is a conflict. Transport headers and tracing belong to the attempt. Carry the initiating trace through job metadata and derive a fresh outgoing trace context from the active attempt. Ignore malformed tracing data.
* **Process command separation:** Producer APIs never link broker clients or hold broker credentials; local workers run their own queues without broker access; migration DDL stays in a separate release command. Every eligible River maintenance leader in a database must recognize all retained job kinds and disable automatic deletion of finalized jobs.
* **Transactional inbox before ACK:** Consumers insert the deduplication receipt keyed by `(logical consumer, event ID)` together with the local mutation and any mandatory follow-up job inside one database transaction, acknowledging the broker only after commit succeeds. Identical redeliveries re-acknowledge without repeating effects; conflicting content under the same event ID is quarantined without overwriting the committed winner.
* **External effects.** Provider calls inside SQL risk charges or mail surviving rollback. Commit intent, stable provider key and job. Call outside SQL and persist the reference. Commit verified terminal outcome with follow-up events. After lost replies inquire by original reference and hold dependent state such as inventory until verification.

## Ordering and mixed-release evolution

Concurrent publishers, retries and recovery can deliver revisions in any order. Decide which facts the product needs before choosing the write.

For a [cached display](../decisions/008-cache.md), commit the projection and receipt together. Acknowledge independently of the cache and let old copies expire. A read that must include a particular revision bypasses both sharing and caching. Verify the local projection has reached that revision or consult the owner directly. Reading the subscriber database alone cannot rule out delivery lag.

* **Append-only consumers** record each verified occurrence once. Independent increments commute when every occurrence has a stable identity. A sum covers the received facts only. Compare against an authoritative total or history to establish completeness.
* **Latest-state views** accept complete snapshots without waiting for predecessors. Check version in the write. Record older receipts without changing state. Projection compares original payload independently of occurrence ID and time. Reject contradictory payloads at current revision and product changes on newer snapshots. Keep no intermediate history or per-revision publication.
* **Sequential state machines** enforce legal transitions in the product transaction. If a missing step is essential, arrange recovery from an authoritative history and define what can progress while waiting. Serial broker delivery cannot repair reversed publication order. The shared subscriber provides no gap buffer or background catch-up.
* **Expand-first rollouts:** Apply additive database migrations first, deploy compatible subscribers and all eligible maintenance leaders next, enable writers of new formats only after readers can handle both old and new shapes, and retire old decoders only after backlog, rollback, quarantine, and backup-restore horizons close.

## Quarantine, lost final delivery, and transactional redrive

* **Broker retries.** Temporary failures and uncertain commits leave the message unacknowledged. Log these outcomes separately. JetStream measures its retry interval from delivery, so slow work leaves less time before another attempt. Size the acknowledgement deadline for the entire handler budget. A lost acknowledgement can cause another delivery after commit.
* **Quarantine.** When storage permits, capture invalid, unsupported, conflicting or exhausted deliveries. Store original subject, complete bytes and reason before terminal signalling. Repeat captures at identical consumer, stream, generation and sequence must match. Never change reasons or reopen closed cases. Sending a terminal signal cannot prove broker receipt.
* **Lost final delivery.** After a crash or uncertain final commit, both receipt and case may be missing. Compare stream history with producer obligations, receipts and open cases. Counters and advisories cannot prove completion. Supply verified originals and historical coordinates to the affected handler. Capture checks contract and receipt and returns open case identity. Check decisions for existing receipts. Capture cannot replace originals, reopen cases or authorize replay.
* **Transactional redrive.** Lock the open case and check the original. Reuse decoder and receipt insert. Only winners apply effects. Verify original identity, receipt and registered evidence before closing in the same transaction. Pending mail needs runnable work and reservations need matching decisions. Roll back any error even in caller-supplied transactions.
* **Scope of a decision.** Discarding closes that case to manual replay. An ordinary delivery can still arrive. Record any permanent prohibition in the product state that guards the action. If stores have diverged, follow [independent restore](../operations/restore.md) before replay.

Provision a persistent explicit-acknowledgement pull consumer over all retained history with one matching filter, complete messages and no inactivity expiry. Pull one message at a time. Fit the largest within local byte and broker request limits. Set fleet-wide pending acknowledgement limits, finite deliveries and acknowledgement windows covering handlers and commits. Compare binding errors to deployment settings before changing durables.

## Capacity, retention, and lifecycle

* **Catch-up.** Backlog drains only when distinct useful completions `μ` exceed arrivals `λ` (`μ > λ`). Size pools across overlapping replicas, workers, surge and migrations. Under saturation reject new obligations after receipt lookup to preserve authorized replay. [Request admission](../building-a-service.md#choose-what-to-limit) can delay lookup.
* **Shutdown.** Withdraw readiness. Stop admission and pulls together. Join work within budget, escalating to cooperative cancellation on expiry. Drain broker connections, flush telemetry and close pools last. Before permanent retirement fence writers and verify no unresolved jobs or open cases across active retention windows.

### When can evidence expire?

**Add delays along each path** from its own start. Keep evidence through the latest absolute deadline, allowing for in-flight commits and clock skew. Include outages, publication retries, subscriber backlog, investigation and redrive. Each restore can revive jobs. Include last permitted restore date, recovery time, remaining delivery and subsequent restores. Unbounded paths preclude automatic age-based deletion.

| Evidence | Before cleanup |
| --- | --- |
| Request receipt | Cover the last permitted client retry, including offline clients and in-flight requests. Preserve the saved result and intent comparison through recovery. Recheck current permissions on replay. |
| Jobs and outbox | Keep cancelled and discarded jobs. Delete completed jobs only under a product-approved cutoff. A broker acknowledgement proves acceptance. Retain the publication, binding and acknowledgement through every subscriber's recovery horizon. A digest alone cannot reconstruct the original bytes. |
| Broker history | Allow for the slowest required subscriber, missed final deliveries, investigation and capture for repair. Check age, byte and message limits and the discard policy separately from the publication deduplication window. |
| Inbox and quarantine | Keep the consumer's event identity and content comparison through the last possible duplicate, including lost ACKs, redrives and restores. Keep original quarantine data until resolution and any required investigation finish. |
| Provider intent and outcome | Keep the original reference, request parameters needed for comparison and decision through reconciliation. The provider's duplicate protection may expire sooner. After an uncertain attempt, retry only within the guaranteed window with the same key and parameters. Otherwise reconcile. A restore cannot restart that window. |

**Invitation resends.** Only local mail extends Invitations with resend. Require the original creator's current read and invite rights and invitation access. Reserve one slot per new request and commit a separate delivery with receipt. Replay recovers acceptance without another slot. Workers check the invitation before preparation and preserve delivery identity through recovery.

**Late requests.** Only receipts link Invitations keys to creation or resend decisions. Losing receipts lets identical authorized retries create invitations or jobs again. Expire receipts only with durable uniqueness or explicit acceptance of fresh execution beyond a published window. Reject expired keys via scoped markers or verifiable expiry. After expiry or on uncertain windows stop retries and reconcile.

**Personal data.** Include receipt contents, quarantined bytes and backups in the product's access and erasure policy. If personal data must expire sooner, minimize what is stored and preserve only permitted evidence. Shorten the replay promise if the necessary evidence cannot be retained.

**Reader lifetime.** Keep decoders for saved intents, replies, jobs and events until the last supported recovery path closes. An empty live queue says nothing about older formats in quarantine or backups.

## Non-promises

This architecture does not guarantee cross-store exactly-once transactions, global message ordering, exact wall-clock delayed execution, infinite retention, automatic convergence of independently restored stores, or rollback across incompatible schema writes. Timeouts end waits only—they never prove whether a commit, publish, or external provider call succeeded.

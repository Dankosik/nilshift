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

Every leader needs decoders for retained arguments and aliases, plus permission to enqueue periodic work. A worker polling a queue needs every handler for that queue. Validate the assembled plan against the River client configuration before connecting. Check each eligible leader on an empty schema as well as a restored one. A startup check cannot detect a future kind that every current process omitted.

Validate local settings and prepare client credentials before connecting to PostgreSQL. The worker checks application grants, assembles the final registry and starts River under one startup deadline. A publishing relay checks the worker role before connecting to its broker. Keep the startup context out of handlers. Register required access checks and client cleanup during assembly. A worker that borrows a pool releases the clients it opens and leaves the pool with its caller. Choose one shutdown budget per process. Conflicting settings prevent startup. The soft stop is part of the total drain budget. Allow additional time for cleanup. If drain expires, leave dependencies open until process exit.

For short local changes, lock the current attempt and commit the business change and job completion together. If the commit reply is lost, release the connection before checking the completed attempt and the product's durable evidence. An inconclusive read leaves the outcome uncertain. Longer operations and external effects need their own rules for ownership and reconciliation.

## Scheduling and downtime

* **Repeatable maintenance.** River keeps the schedule in the leader's memory. Share one schedule across all eligible leaders in a schema, including relays. Each needs permission to enqueue, while only the assigned worker polls the target queue. Leadership changes trigger a fresh scan. Outstanding scans coalesce and missed ticks can disappear. For example, expired browser sessions can be pruned in batches, leaving locked rows for the next pass. A service without River can invoke the same cleanup from an external scheduler under a bounded deadline.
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

The producer commits one Protobuf envelope per occurrence. Its versioned subject identifies the payload contract. The envelope carries the same subject as the broker message, the event and entity identities, occurrence time, optional revision and causal link, and the original business payload. The broker derives the publisher's authority from its credentials and subject permissions. The relay uses the event identity for broker deduplication.

Run the relay as a River worker with its own broker credentials. Every relay must validate the destination and contract before sending. The service decides what additional evidence is required.

* **Informational events.** Invitations checks the configured route and the invitation identity in the payload. This detects a mismatched message but cannot establish that the sending decision survived a restore. Pause publication until the owner reconciles original commands and downstream effects.
* **Authoritative events.** Orders and Payments keep the event ID, queue job ID and digest of the complete serialized event with the decision. Verify the reference and the permitted stream before sending. A replacement job with identical bytes still fails. Payments also checks the decoded outcome against the recorded fact. Preserve the selected destination with the decision if one contract can target multiple streams.

Missing evidence and a proven mismatch each stop that publication and retain the job for investigation. A failed read allows a bounded retry. Cancellation before publication prevents sending. Once a send has started, a lost reply leaves acceptance uncertain. Retry the original job with unchanged bytes and identity. Record success only for an acknowledgement from the intended stream with a positive sequence.

The standard route pairs a typed contract with one fixed destination. New occurrences receive their identity when recorded. A product that has already assigned the identity uses the explicit encoder and transactional recorder. Both paths preserve the same envelope format. The verifier decodes the retained payload for comparison and always sends the original bytes. Invalid or unsupported event contracts stop the job. A custom verifier must distinguish missing evidence and proven contradictions from a temporarily unavailable store.

## Verify delivery before enabling writers

Use the provisioning identity to inspect the effective stream and durable consumer after creation or a configuration change. Pass both to the shared delivery check with the expected stream, filter, durable name and subscriber time budget. Runtime subscribers check their own consumer settings at bind time. Publishers and subscribers need no stream administration rights.

Use a file-backed limits stream with publish acknowledgements enabled and a finite maximum message size. The deployment check rejects a maximum that reaches or exceeds the smaller of the local pull budget and any broker request cap. Leave room for delivery metadata. Verify the largest supported message through the actual route, including headers and subject lengths. A configuration comparison alone cannot establish that the message fits, that routing and permissions work, or that retained older messages still fit a reduced limit.

Set the storage and retention limits, discard policy, replication and retry horizons from the product's recovery promise. Test a publication under the relay identity and a committed effect under each required subscriber identity before enabling traffic. Connection readiness alone does not establish that delivery works.

## Core delivery invariants

* **Keep external calls outside database transactions.** Perform initial authorization, receipt lookup and external reads before opening the write transaction. Recheck mutable permissions in the owning database inside the transaction. Commit business state, idempotency receipt and durable job or outbox record atomically. Publish to the broker and call external providers outside SQL transactions.
* **Immutable publication bytes.** Serialize once in the deciding transaction. Store the target stream, event ID and original envelope in the job. Always send those bytes, including after a lost acknowledgement. Protobuf reserialization can change the bytes even when fields compare equal.
* **Publication identity.** Hash the complete original envelope. A change to the subject, occurrence time, entity, revision, causal link or payload under the same ID is a conflict. Transport headers and tracing belong to the attempt. Carry the initiating trace through job metadata and derive a fresh outgoing trace context from the active attempt. Ignore malformed tracing data.
* **Process command separation:** Producer APIs never link broker clients or hold broker credentials; local workers run their own queues without broker access; migration DDL stays in a separate release command. Every eligible River maintenance leader in a database must recognize all retained job kinds and disable automatic deletion of finalized jobs.
* **Transactional inbox before ACK:** Consumers insert the deduplication receipt keyed by `(logical consumer, event ID)` together with the local mutation and any mandatory follow-up job inside one database transaction, acknowledging the broker only after commit succeeds. Identical redeliveries re-acknowledge without repeating effects; conflicting content under the same event ID is quarantined without overwriting the committed winner.
* **External side effects:** Calling an external provider (payment gateway, email API) inside a database transaction risks charging or sending before a rollback. Split external effects into three explicit steps: commit intent + stable provider key + durable job; call the provider outside SQL and persist its reference; commit the verified terminal outcome and any follow-up event. After a lost provider reply, inquire by original reference and hold downstream state (such as reserved inventory) until verified.

## Ordering and mixed-release evolution

Concurrent publishers, retries and recovery can deliver revisions in any order. Decide which facts the product needs before choosing the write.

For a [cached display](../decisions/008-cache.md), commit the projection and receipt together. Acknowledge independently of the cache and let old copies expire. A read that must include a particular revision bypasses both sharing and caching. Verify the local projection has reached that revision or consult the owner directly. Reading the subscriber database alone cannot rule out delivery lag.

* **Append-only consumers** record each verified occurrence once. Independent increments commute when every occurrence has a stable identity. A sum covers the received facts only. Compare against an authoritative total or history to establish completeness.
* **Latest-state views** accept a self-contained snapshot without waiting for earlier revisions. Apply the version predicate in the database write. Preserve the current value on older arrivals and record their receipts. Projection compares the original business payload independently of the occurrence ID and time. It rejects a different payload at the current revision and a change of product on a newer snapshot. It retains no intermediate history and publishes no per-revision result.
* **Sequential state machines** enforce legal transitions in the product transaction. If a missing step is essential, arrange recovery from an authoritative history and define what can progress while waiting. Serial broker delivery cannot repair reversed publication order. The shared subscriber provides no gap buffer or background catch-up.
* **Expand-first rollouts:** Apply additive database migrations first, deploy compatible subscribers and all eligible maintenance leaders next, enable writers of new formats only after readers can handle both old and new shapes, and retire old decoders only after backlog, rollback, quarantine, and backup-restore horizons close.

## Quarantine, lost final delivery, and transactional redrive

* **Broker retries.** Temporary failures and uncertain commits leave the message unacknowledged. Log these outcomes separately. JetStream measures its retry interval from delivery, so slow work leaves less time before another attempt. Size the acknowledgement deadline for the entire handler budget. A lost acknowledgement can cause another delivery after commit.
* **Retain complete originals.** Quarantine invalid, unsupported or conflicting messages and exhausted failures when storage is available. Save the original subject, complete event bytes and reason before sending a terminal signal. Repeated capture at the same consumer, stream, generation and sequence must match the original. It cannot change the reason or reopen a closed case. Sending a terminal signal does not confirm broker receipt.
* **Lost final delivery.** A crash or uncertain commit on the last attempt can leave no receipt and no local case. Check retained stream history against producer obligations, inbox receipts and open cases. Broker counters and advisories alone cannot prove completion. Give the affected handler the verified original and its historical coordinates. Capture checks the contract and receipt, then returns the open case identity. An existing receipt calls for checking the decision. Repeating capture cannot replace an original or reopen a closed case. Capture grants no permission to replay.
* **Transactional redrive.** Lock the open case, check the original and replay through the same decoder and receipt insert. Only the winner runs the product effect. Confirm the original identity, receipt and any registered product evidence before closing the case in that transaction. For example, a pending email needs runnable work and a reservation needs its matching decision. Roll back on any error, including when the caller supplied the transaction.
* **Scope of a decision.** Discarding closes that case to manual replay. An ordinary delivery can still arrive. Record any permanent prohibition in the product state that guards the action. If stores have diverged, follow [independent restore](../operations/restore.md) before replay.

Provision a persistent, explicit-acknowledgement pull consumer over the full retained history with one matching subject filter, complete messages and no inactivity expiry. The subscriber pulls one message at a time with a local byte budget. Provision streams so the largest message fits that budget and the broker's request limit. Choose the shared pending acknowledgement limit for the subscriber fleet. Keep the delivery count finite and every acknowledgement window long enough for the handler and its commit. If binding fails, compare the reported setting with the deployment profile before changing the durable.

## Capacity, retention, and lifecycle

* **Backlog catch-up requires spare throughput.** If new obligations arrive at rate `λ` and distinct useful completions run at rate `μ`, backlog drains only when `μ > λ`. Size database connection pools across all overlapping replicas, workers, surge capacity and migrations. Under saturation, reject new obligations after receipt lookup so authorized replays can still recover a decision. [Request admission](../building-a-service.md#choose-what-to-limit) can delay even that lookup.
* **Ordered shutdown and safe retirement:** On termination, withdraw readiness, stop admitting work and pulling deliveries through a single synchronization point, join in-flight work within budget (escalating to cooperative cancellation if exceeded), drain broker connections, flush telemetry, and close database pools last. Before retiring a worker or consumer permanently, fence writers first and verify zero unresolved jobs or open quarantine cases across active retention windows.

### When can evidence expire?

For each operation, work out the latest time each piece of evidence can be needed. **Add delays along each path** from its own starting point, then take the latest absolute deadline across alternatives. Account for in-flight commits and clock skew. A relay can wait through an outage, retry publication, then face subscriber backlog, investigation and redrive. Each permitted restore can reintroduce a pending job. Include the last restore date, recovery time and remaining delivery path, including any subsequent restores. An unbounded path gives no safe age for automatic deletion.

| Evidence | Before cleanup |
| --- | --- |
| Request receipt | Cover the last permitted client retry, including offline clients and in-flight requests. Preserve the saved result and intent comparison through recovery. Recheck current permissions on replay. |
| Jobs and outbox | Keep cancelled and discarded jobs. Delete completed jobs only under a product-approved cutoff. A broker acknowledgement proves acceptance. Retain the publication, binding and acknowledgement through every subscriber's recovery horizon. A digest alone cannot reconstruct the original bytes. |
| Broker history | Allow for the slowest required subscriber, missed final deliveries, investigation and capture for repair. Check age, byte and message limits and the discard policy separately from the publication deduplication window. |
| Inbox and quarantine | Keep the consumer's event identity and content comparison through the last possible duplicate, including lost ACKs, redrives and restores. Keep original quarantine data until resolution and any required investigation finish. |
| Provider intent and outcome | Keep the original reference, request parameters needed for comparison and decision through reconciliation. The provider's duplicate protection may expire sooner. After an uncertain attempt, retry only within the guaranteed window with the same key and parameters. Otherwise reconcile. A restore cannot restart that window. |

**Sending another invitation email.** Only the local mail API extends the common Invitations contract with a resend operation. The original creator must still have read and invite permissions and access to the invitation. A new request reserves a sending slot and commits a separate delivery with its receipt. Replaying a request recovers the same acceptance without consuming a slot. The worker checks the original invitation before preparing the message and retains the delivery identity when recovering a failed attempt.

**Late requests.** Invitations uses the receipt as its only link from the caller's key to a creation or resend decision. Without it, an identical authorized retry can create another invitation or another mail job. Do not age out receipts unless a durable uniqueness rule still prevents duplicate effects or the product explicitly accepts that requests beyond a published window may execute as new. To reject expired keys, keep a scoped marker or enforce a verifiable expiry. When the window has elapsed or is unknown, clients should stop retrying and reconcile the original operation.

**Personal data.** Include receipt contents, quarantined bytes and backups in the product's access and erasure policy. If personal data must expire sooner, minimize what is stored and preserve only permitted evidence. Shorten the replay promise if the necessary evidence cannot be retained.

**Reader lifetime.** Keep decoders for saved intents, replies, jobs and events until the last supported recovery path closes. An empty live queue says nothing about older formats in quarantine or backups.

## Non-promises

This architecture does not guarantee cross-store exactly-once transactions, global message ordering, exact wall-clock delayed execution, infinite retention, automatic convergence of independently restored stores, or rollback across incompatible schema writes. Timeouts end waits only—they never prove whether a commit, publish, or external provider call succeeded.

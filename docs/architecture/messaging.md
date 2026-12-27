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

Give each database profile one shared description of its job kinds, queues and schedules. Each process registers its own handlers first, then completes the shared plan. Every leader needs decoders for retained arguments and aliases, plus permission to enqueue periodic work. A worker polling a queue needs every handler for that queue. Check each eligible leader on an empty schema as well as a restored one. A startup check cannot detect a future kind that every current process omitted.

Validate local settings and prepare client credentials before connecting to PostgreSQL. The worker checks application grants, assembles the final registry and starts River under one startup deadline. A publishing relay checks the worker role before connecting to its broker. Keep the startup context out of handlers. Give the process ownership of clients as soon as they open. On shutdown the soft stop is part of the total drain budget. Allow additional time for cleanup. If drain expires, leave dependencies open until process exit.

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

Choose a publication policy explicitly for every relay. The producer binds its event contract and destination at startup, checks queue access and records the original message in the business transaction. A producer that already enqueues other work can reuse its inserter.

* **Fixed envelope.** Check the configured stream, subject, event contract and envelope integrity on every attempt. Invitations accepts the cost of manual reconciliation. After an independent restore, pause publication until the owner reconciles original commands and downstream effects. A valid envelope alone cannot establish that its sending decision survived.
* **Verified decision.** Use this when another service changes inventory or incurs an obligation. Commit the event ID, queue job ID and digest of the original envelope with the owning decision. Before sending, check the contract and destination, read the immutable decision and compare all three values. A replacement job with identical bytes still fails. Orders uses its existing draft decision. Payments links publication to the accepted fact. These checks assume the owner can establish the integrity of its own history.

Missing evidence and a proven mismatch each stop that publication and retain the job for investigation. A failed read allows a bounded retry. Cancellation before publication prevents sending. Once a send has started, a lost reply leaves acceptance uncertain. Retry the original job with unchanged bytes and identity. Record success only for an acknowledgement from the intended stream with a positive sequence.

## Core delivery invariants

* **Keep external calls outside database transactions.** Perform initial authorization, receipt lookup and external reads before opening the write transaction. Recheck mutable permissions in the owning database inside the transaction. Commit business state, idempotency receipt and durable job or outbox record atomically. Publish to the broker and call external providers outside SQL transactions.
* **Immutable publication bytes:** Encode binary event payloads once inside the winning write transaction (Protobuf serialization is not canonical) and bind destination, subject, immutable attributes, original raw occurrence timestamp, and payload digest to the stored obligation. Retries and redrives resend exact original bytes rather than re-reading mutable domain rows.
* **Publication identity:** The stored digest must remain reproducible for every retained job, including jobs restored from backups. Changes to envelope serialization must preserve the digest for those jobs or migrate their obligations together. Trace context is excluded because each delivery attempt can start a new trace.
* **Process command separation:** Producer APIs never link broker clients or hold broker credentials; local workers run their own queues without broker access; migration DDL stays in a separate release command. Every eligible River maintenance leader in a database must recognize all retained job kinds and disable automatic deletion of unresolved cancelled or discarded jobs.
* **Transactional inbox before ACK:** Consumers insert the deduplication receipt keyed by `(logical consumer, event ID)` together with the local mutation and any mandatory follow-up job inside one database transaction, acknowledging the broker only after commit succeeds. Identical redeliveries re-acknowledge without repeating effects; conflicting content under the same event ID is quarantined without overwriting the committed winner.
* **External side effects:** Calling an external provider (payment gateway, email API) inside a database transaction risks charging or sending before a rollback. Split external effects into three explicit steps: commit intent + stable provider key + durable job; call the provider outside SQL and persist its reference; commit the verified terminal outcome and any follow-up event. After a lost provider reply, inquire by original reference and hold downstream state (such as reserved inventory) until verified.

## Ordering and mixed-release evolution

Independent event delivery provides **no global ordering** and **no automatic per-entity ordering** (concurrent writers, retries, and rescues can deliver a later revision before an earlier one):

* **Append-only consumers** record each verified occurrence once.
* **Latest-state views** ignore older revisions when intermediate transitions are dispensable.
* **Sequential state machines** enforce legal transitions and expected revisions inside the effect transaction, durably parking out-of-order successors separately from applied inbox receipts until missing predecessors are recovered.
* **Expand-first rollouts:** Apply additive database migrations first, deploy compatible subscribers and all eligible maintenance leaders next, enable writers of new formats only after readers can handle both old and new shapes, and retire old decoders only after backlog, rollback, quarantine, and backup-restore horizons close.

## Quarantine, lost final delivery, and transactional redrive

* **Retain complete originals:** Commit permanently invalid, unsupported, or conflicting deliveries to durable quarantine (keyed by logical consumer, stream generation, and sequence, preserving raw headers and bytes) **before** sending a terminal broker acknowledgement.
* **Advisories and broker counters are insufficient:** When a consumer exhausts finite delivery attempts and crashes before committing, a one-time broker max-delivery advisory can be lost, leaving pending counts at zero while the event was never applied. Operators inspect retained JetStream stream history (with standard NATS tooling) alongside read-only inbox and quarantine views to verify delivery gaps before taking recovery action.
* **Transactional redrive.** After fixing the cause, lock the open case and validate its original contents. Run the normal handler only when the receipt is absent. Before closing the case, compare the receipt and all evidence required by this profile on the same transaction, including when the receipt already existed. For a required publication, verify the applied revision, domain state, original job, destination, causation and binding. A missing job leaves the case open even when the business effect is visible.
* **One committed effect.** Register a decoder and a transactional effect together. Ordinary delivery and redrive accept the same inbox handler. The inbox runs the effect only after winning the receipt insert, so duplicate deliveries cannot repeat the business change or enqueue another follow-up. When the service owns the transaction, roll it back on any error.
* **Out-of-order revisions.** The ordered inbox retains the first delivery in a service-owned journal. Enforce uniqueness per consumer on both event identity and entity revision. The service exposes the journal and predecessor readiness through an updatable database view. The inbox validates the retained delivery, checks readiness and wins the receipt before passing a transaction to business code. A gap leaves only the pending delivery. Normal delivery, repair and redrive use this same path.
* **Finishing a revision.** The product checks the exact predecessor and legal transition in its conditional write. The ordered handler owns journal completion and verifies it before commit. With a required publication, it also records the causally linked job and binds it to the applied revision in the same transaction. New services install one journal snapshot, either plain or with publication. Existing services extend the working view and grants before switching subscribers. Never infer historical publication evidence from an applied revision alone. Keep only one completion writer per transaction.
* **After acknowledgement.** A parked revision belongs to the subscriber. Its reconciliation loop revisits ready revisions in bounded passes with a fixed upper position and short transactions. A locked projection can delay that entity while other entities advance. Watch the oldest wait, predecessor gaps, blocked chains, conflicts, last successful pass and uncertain acknowledgements. A quiet broker cannot establish a complete history.
* **Conflict repair.** Stop competing work and publication for the affected stream. Compare the retained original, stream generation, position, case and receipts with an independent history. Correct the cause first. An authorized owner can supply the unchanged original and a recorded decision with its evidence reference to reopen a recoverable conflict and retry it atomically. Failure preserves the conflict and open case. If the original or continuity is unproven, follow [independent restore](../operations/restore.md) and require the owner to restore the missing history or explicitly establish a new baseline. Never publish a corrected copy into the shared stream.

## Capacity, retention, and lifecycle

* **Backlog catch-up requires spare throughput.** If new obligations arrive at rate `λ` and distinct useful completions run at rate `μ`, backlog drains only when `μ > λ`. Size database connection pools across all overlapping replicas, workers, surge capacity and migrations. Under saturation, reject new obligations after receipt lookup so authorized replays can still recover a decision. [Request admission](../building-a-service.md#choose-what-to-limit) can delay even that lookup.
* **Ordered shutdown and safe retirement:** On termination, withdraw readiness, stop admitting work and pulling deliveries through a single synchronization point, join in-flight work within budget (escalating to cooperative cancellation if exceeded), drain broker connections, flush telemetry, and close database pools last. Before retiring a worker or consumer permanently, fence writers first and verify zero unresolved jobs or open quarantine cases across active retention windows.

### When can evidence expire?

For each operation, work out the latest time each piece of evidence can be needed. **Add delays along each path** from its own starting point, then take the latest absolute deadline across alternatives. Account for in-flight commits and clock skew. A relay can wait through an outage, retry publication, then face subscriber backlog, investigation and redrive. Each permitted restore can reintroduce a pending job. Include the last restore date, recovery time and remaining delivery path, including any subsequent restores. An unbounded path gives no safe age for automatic deletion.

| Evidence | Before cleanup |
| --- | --- |
| Request receipt | Cover the last permitted client retry, including offline clients and in-flight requests. Preserve the saved result and intent comparison through recovery. Recheck current permissions on replay. |
| Jobs and outbox | Keep cancelled, discarded and completed jobs by default. A broker acknowledgement proves acceptance. Retain the publication, binding and acknowledgement through every subscriber's recovery horizon. A digest alone cannot reconstruct the original bytes. |
| Broker history | Allow for the slowest required subscriber, missed final deliveries, investigation and capture for repair. Check age, byte and message limits and the discard policy separately from the publication deduplication window. |
| Inbox and quarantine | Keep the consumer's event identity and content comparison through the last possible duplicate, including lost ACKs, redrives and restores. Keep original quarantine data until resolution and any required investigation finish. |
| Provider intent and outcome | Keep the original reference, request parameters needed for comparison and decision through reconciliation. The provider's duplicate protection may expire sooner. After an uncertain attempt, retry only within the guaranteed window with the same key and parameters. Otherwise reconcile. A restore cannot restart that window. |

**Deferred revisions.** Projection can acknowledge durable storage of an out-of-order revision before it has an applied inbox receipt. Repair checks the predecessor and quarantine before committing the effect, receipt and continuation together. Keep the original delivery through pending, conflict and applied states. Even an applied duplicate needs comparison. A missing bound publication leaves recovery uncertain.

**Sending another invitation email.** Only the local mail API extends the common Invitations contract with a resend operation. The original creator must still have read and invite permissions and access to the invitation. A new request reserves a sending slot and commits a separate delivery with its receipt. Replaying a request recovers the same acceptance without consuming a slot. The worker checks the original invitation before preparing the message and retains the delivery identity when recovering a failed attempt.

**Late requests.** Invitations uses the receipt as its only link from the caller's key to a creation or resend decision. Without it, an identical authorized retry can create another invitation or another mail job. Do not age out receipts unless a durable uniqueness rule still prevents duplicate effects or the product explicitly accepts that requests beyond a published window may execute as new. To reject expired keys, keep a scoped marker or enforce a verifiable expiry. When the window has elapsed or is unknown, clients should stop retrying and reconcile the original operation.

**Personal data.** Include receipt contents, quarantined bytes and backups in the product's access and erasure policy. If personal data must expire sooner, minimize what is stored and preserve only permitted evidence. Shorten the replay promise if the necessary evidence cannot be retained.

**Reader lifetime.** Keep decoders for saved intents, replies, jobs and events until the last supported recovery path closes. An empty live queue says nothing about older formats in quarantine or backups.

## Non-promises

This architecture does not guarantee cross-store exactly-once transactions, global message ordering, exact wall-clock delayed execution, infinite retention, automatic convergence of independently restored stores, or rollback across incompatible schema writes. Timeouts end waits only—they never prove whether a commit, publish, or external provider call succeeded.

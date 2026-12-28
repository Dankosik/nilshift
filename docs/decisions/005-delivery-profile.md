# ADR 005 — PostgreSQL publication and independent event delivery

Supersedes provisional ADR 002.

## Decision

Select only the required components of the self-hostable PostgreSQL, River OSS and NATS JetStream stack.

* **Local work.** Commit delayed and background River jobs with business state. Stateless and single-service workloads need no broker.
* **Webhooks.** Commit verified receipt and job before replying. Serialize conflicts, repair and effects on the independently retained receipt. Only the current attempt commits effect, decision and completion. Short local effects can commit with receipts under one role.
* **Review.** Operators atomically authorize and record review per conflict variant. Workers alone check providers and settle, so new disputes may surface only at execution.
* **Outbox.** Producer APIs commit change, receipt and immutable job (event ID, stream, encoded bytes) without broker clients. Dedicated River relays verify routes, publish outside SQL without serving HTTP and complete on verified ACK. Use headers for deduplication and tracing. Keep business fields in immutable events for conflict checks and replay.
* **JetStream.** File-backed limits retention keeps subscriber histories independent. Assign each subscriber a durable pull consumer with explicit ACKs.
* **Inbox.** Atomically commit receipt, effect and mandatory follow-ups before ACK. Compare immutable bytes before re-acknowledging duplicates. Quarantine conflicts without replacing decisions. Only queued follow-ups need job dependencies.
* **Recovery.** Limit deliveries. Commit quarantine before terminal ACK. Redrive through inbox transactions. Use retained streams and diagnostics for operator review without custom CLI frameworks.
* **Retention.** Before enabling writers verify every leader recognizes retained kinds and disables automatic expiry. Keep exhausted and cancelled jobs. Publications may hold the only original and ACK. Reserve deletion for trusted operators targeting one approved queue and kind. Preserve worker queue and leadership rights.

## Changing local work

Startup checks every retained kind and queue against the registry, including aliases. A distinct kind keeps incompatible work out of a running worker's fetches. An old worker may then refuse to restart, and an old leader can discard stuck jobs of unknown kinds on any queue. Register new kinds on every eligible leader before use. Preserve old handlers or proven compatible aliases for retained work.

An ID can point to a new business instruction even when the job bytes still decode. Handle known no-ops explicitly and reject unknown instructions before committing. On a disposable database, retain old jobs and their business rows through migration. Run the candidate against that backlog and the previous worker against new writes, both live and at restart. Check the original job, attempts and committed effects together. A rejected attempt can exhaust retries while the request stays pending.

Keep new writes disabled until incompatible workers have drained and cannot return through restart or rollback. After exposure, stop incompatible consumers and reconcile accepted receipts against business records even for completed jobs. For a return, check terminal status and a single reversal matching the original credit's recipient and amount, if credited. Hold ambiguous cases for review. Retry the identified job only with a compatible, replay-safe handler. Verify the repair and a second replay leave the same ledger.

## Evidence and progress

Bind authoritative facts to original bytes and job in the deciding transaction. Verify binding, destination and envelope before publication or revival. Hold absent or contradictory evidence for reconciliation. Retry temporary read failures.

Handle duplicates and reordering. When ignoring an older snapshot, commit that decision with its receipt and leave current state unchanged. Persist follow-ups or leave events open. Never ACK just to await predecessors. Sequential products need complete history, store-enforced transitions and gap repair. A universal buffer adds a queue without ensuring progress.

Bind each consumer to its handler and recovery checks. Shared contracts can imply different effects. Verify binding and envelope identity on delivery and recovery. Match decoded facts against durable state before closing quarantine even on duplicates. Reconcile independent restores separately.

## Alternatives and reversal triggers

No global ordering, cross-store exactly-once, infinite retention or automatic restore convergence. Revisit for outages beyond retention, mandatory per-entity publication order without consumer repair or measured growth exceeding cleanup capacity.

| Alternative | Fit and cost |
| --- | --- |
| Direct publish | Disposable notices only. Crashes can lose or invent events |
| Separate PostgreSQL outbox | Archival, sequencing and narrower grants require leasing, fairness, cleanup and repair |
| CDC (Debezium) and Kafka | Existing streams, partition ordering or log-scale replay justify slot WAL and partition operations |
| RabbitMQ | AMQP |
| Temporal | Long-running orchestration with complex timers |

[Messaging architecture](../architecture/messaging.md) · [Independent restore](../operations/restore.md)

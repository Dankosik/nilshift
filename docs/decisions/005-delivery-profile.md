# ADR 005 — PostgreSQL publication and independent event delivery

Supersedes provisional ADR 002.

## Decision

Combine durable local jobs, transactional publication, and independent event consumption on a minimal self-hostable stack—PostgreSQL, River OSS, and NATS JetStream—without requiring every service to adopt all components:

* **Durable local work without a broker:** Commit business state and delayed or background jobs in one PostgreSQL transaction via River; stateless or single-service workloads need no broker.
* **Webhooks.** Commit verified receipt and job before replying. Serialize conflicts, recovery and application on the receipt. Only the current attempt may commit effect, decision and job completion together. Retain receipts independently. Short local effects can commit directly with receipts under one dedicated role.
* **Webhook recovery:** Keep provider access and business decisions in the ordinary worker. The operator authorizes work and records the review atomically. This delays detection of new disputes until execution and avoids a second settlement path. Identify conflicts separately so reviewing one variant cannot release a newer one.
* **Outbox.** Atomically commit winning change, receipt and immutable job with event ID, stream and complete encoded event. A dedicated River worker verifies routing, publishes outside SQL and completes only on verified broker acknowledgement. Headers carry deduplication and tracing. Business attributes stay in the immutable event for replay and conflict detection.
* **Independent delivery via JetStream:** Use file-backed limits-policy streams so one consumer's acknowledgement never removes another consumer's history. Each logical subscriber uses its own durable pull consumer with explicit acknowledgement.
* **Transactional inbox:** Commit the consumer deduplication receipt, local state mutation, and any mandatory follow-up job in one database transaction before acknowledging the broker. On duplicate redelivery, verify immutable content matches before re-acknowledging; quarantine conflicting content without overwriting the committed effect.
* **Strict process separation:** Producer APIs enqueue obligations without importing broker clients; relays publish without serving client HTTP; plain subscribers consume without needing job-queue dependencies unless they enqueue mandatory follow-ups.
* **Recovery.** Retain exhausted and cancelled jobs. Before new writers, ensure every leader recognizes retained kinds. Pair finite broker deliveries with quarantine committed before terminal acknowledgement, transactional inbox redrive and operator review of retained streams and diagnostics. Avoid custom approval or reconciliation CLI frameworks.
* **Cleanup.** Disable automatic expiry on every leader. Publications may hold the only original and acknowledgement even when other jobs in the queue can expire. Only trusted operators delete one approved kind and queue at a time. Workers retain queue and leadership maintenance rights.

## Evidence and progress

Verify destination and immutable envelope. Bind authoritative facts to original bytes and job in the deciding transaction. Verify before sending or reviving. Hold missing or conflicting evidence for reconciliation. Recheck temporary read failures later.

Tolerate duplicates and arbitrary order. Commit decisions, including ignored older snapshots, with receipts. Persist required follow-ups or leave events unresolved. Never acknowledge a revision merely to await its predecessor.

Products that need every transition in sequence must choose a source of complete history, enforce the transition in the owning store and define how to close gaps. A universal buffer would make every such subscriber operate a second queue without proving that its missing facts will arrive.

Bind logical consumers to handlers. Verify binding and original envelope identity on delivery and recovery. Handlers sharing a contract can owe different effects. Register recovery evidence with handlers and compare decoded facts to durable state before closing quarantine, even on duplicates. Reconcile independent restores outside ordinary redrive.

## Alternatives and reversal triggers

* **Non-promises:** This profile does not promise global ordering, cross-store exactly-once transactions, infinite retention, or automatic convergence after independent store restores.
* **Alternatives:**
  * *Direct broker publish* loses events or emits phantom work across crashes; suitable only for expendable notices.
  * *Dedicated PostgreSQL outbox table* buys independent archival, sequencing, and narrower grants at the cost of building and operating custom leasing, fairness, cleanup, and repair.
  * *CDC (e.g. Debezium) + Kafka* fits existing streaming platforms, strict partitioned ordering, or log-scale replay, adding replication-slot WAL management and partition operations.
  * *RabbitMQ or Temporal* fit AMQP ecosystems or long-running centrally orchestrated workflows with complex timers.
* **Reopen when:** Outages routinely outlive bounded retention, strict per-entity publication ordering becomes mandatory without consumer-side gap repair, or selective cleanup can no longer keep up with measured storage growth.

[Messaging architecture](../architecture/messaging.md) · [Independent restore](../operations/restore.md)

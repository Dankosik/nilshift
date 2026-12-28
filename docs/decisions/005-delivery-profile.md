# ADR 005 — PostgreSQL publication and independent event delivery

Supersedes provisional ADR 002.

## Decision

Combine durable local jobs, transactional publication, and independent event consumption on a minimal self-hostable stack—PostgreSQL, River OSS, and NATS JetStream—without requiring every service to adopt all components:

* **Durable local work without a broker:** Commit business state and delayed or background jobs in one PostgreSQL transaction via River; stateless or single-service workloads need no broker.
* **Incoming webhooks:** Commit the verified receipt and its required job together before replying. Serialize conflicting deliveries, recovery and application on the receipt. Only the current attempt may commit an effect together with its decision and job completion. Keep the receipt independent of queue retention. A short local effect may instead commit directly with its receipt under a single purpose-specific role.
* **Webhook recovery:** Keep provider access and business decisions in the ordinary worker. The operator authorizes work and records the review atomically. This delays detection of new disputes until execution and avoids a second settlement path. Identify conflicts separately so reviewing one variant cannot release a newer one.
* **Transactional outbox:** Commit the winning business change, idempotency receipt, and an immutable publication job containing the event ID, target stream and complete encoded event in one database transaction. A dedicated River worker verifies the route, publishes outside SQL transactions and completes only on verified broker acknowledgement. Transport headers carry deduplication and tracing data. Keeping business attributes inside the event gives both replay and conflict detection one immutable input.
* **Independent delivery via JetStream:** Use file-backed limits-policy streams so one consumer's acknowledgement never removes another consumer's history. Each logical subscriber uses its own durable pull consumer with explicit acknowledgement.
* **Transactional inbox:** Commit the consumer deduplication receipt, local state mutation, and any mandatory follow-up job in one database transaction before acknowledging the broker. On duplicate redelivery, verify immutable content matches before re-acknowledging; quarantine conflicting content without overwriting the committed effect.
* **Strict process separation:** Producer APIs enqueue obligations without importing broker clients; relays publish without serving client HTTP; plain subscribers consume without needing job-queue dependencies unless they enqueue mandatory follow-ups.
* **Finite retries and explicit recovery:** Retain exhausted or cancelled jobs (disable silent auto-deletion on every maintenance leader) and ensure every eligible maintenance leader recognizes all retained job kinds before introducing new writers. Pair finite broker delivery limits with durable quarantine (committed before terminal acknowledgement), transactional inbox redrive, and operator inspection over retained stream history and diagnostic views instead of bespoke approval or reconciliation CLI frameworks.
* **Selective cleanup.** Disable automatic expiry of finalized jobs on every leader. A publication job can hold the producer's only original and acknowledgement. Other jobs in the same queue may outlive their usefulness much earlier. Reserve deletion for a trusted operator working on one approved kind and queue at a time. Workers retain permission to maintain queues and leadership.

## Evidence and progress

Validate the destination and immutable envelope before publishing. When publication asserts an authoritative business fact, bind the original bytes and job to that fact in the deciding transaction. Verify the binding before sending or reviving the job. Hold missing or conflicting evidence for reconciliation. A temporary failure to read evidence permits a later check.

Every subscription must tolerate duplicates and arbitrary delivery order. A successful decision can include ignoring an older snapshot. Record that decision in the same transaction as the receipt. An event that needs more work must leave a durable product obligation or remain unresolved. The inbox never acknowledges a revision merely to wait for its predecessor.

Products that need every transition in sequence must choose a source of complete history, enforce the transition in the owning store and define how to close gaps. A universal buffer would make every such subscriber operate a second queue without proving that its missing facts will arrive.

Bind the logical consumer to its handler. Both live delivery and recovery must agree with that binding and the identity of the original envelope. Two handlers accepting the same contract can owe different business effects. Register any required recovery evidence with the handler and check the decoded fact against durable state before resolving a quarantine case, even on a duplicate receipt. Independent store restores require reconciliation outside ordinary redrive.

## Alternatives and reversal triggers

* **Non-promises:** This profile does not promise global ordering, cross-store exactly-once transactions, infinite retention, or automatic convergence after independent store restores.
* **Alternatives:**
  * *Direct broker publish* loses events or emits phantom work across crashes; suitable only for expendable notices.
  * *Dedicated PostgreSQL outbox table* buys independent archival, sequencing, and narrower grants at the cost of building and operating custom leasing, fairness, cleanup, and repair.
  * *CDC (e.g. Debezium) + Kafka* fits existing streaming platforms, strict partitioned ordering, or log-scale replay, adding replication-slot WAL management and partition operations.
  * *RabbitMQ or Temporal* fit AMQP ecosystems or long-running centrally orchestrated workflows with complex timers.
* **Reopen when:** Outages routinely outlive bounded retention, strict per-entity publication ordering becomes mandatory without consumer-side gap repair, or selective cleanup can no longer keep up with measured storage growth.

[Messaging architecture](../architecture/messaging.md) · [Independent restore](../operations/restore.md)

# Roadmap for a composable Go backend

[Vision](vision.md) · [Shared vocabulary](architecture/README.md#shared-vocabulary) · [Building a service](building-a-service.md) · [Design for reuse](development/contributing.md#design-for-reuse)

**The unit of reuse is a product operation.** A verified caller can invoke it directly, through an existing HTTP server or through a nilshift runner. The next question is how much work a new product still has to do to adopt that operation safely.

## What works today

| Capability | Demonstrated behavior | Boundary |
| --- | --- | --- |
| [Team invitations](../examples/README.md#retry-an-invitation) | Direct Go and HTTP callers recover the same creation. A retry preserves the ID and the queued job. The full service also reads the invitation and accepts a deliberate resend under a separate key and quota | The compact example reports replay. The full service returns a resource link. Each keeps its own client contract |
| [Existing HTTP hosts](building-a-service.md#use-an-existing-server) | A Kratos application called the method from its own route and also mounted a protected Go handler. Both paths recovered a lost reply on the same database. The host retained its pool after shutdown | This exercise used nilshift's Bearer verification. Each host must establish trust, enforce admission and own its lifecycle. Other frameworks need their own evidence |
| [Recovery by key](building-a-service.md#recover-a-write-by-key) | Booking separates competing requests for the last room from retries of one request. [Export replay](architecture/exports.md#assemble-a-service) checks the original run and current access before comparing intent | The product enforces room availability and decides who can see a result. An unknown commit outcome still requires reconciliation |
| [Changes across releases](operations/release.md#schema-and-database-releases) | A newer invitation worker completed pending mail from the previous release. Compatible older readers and workers could also recover the newer resend | Rollback depends on the specific stored decisions, queued work and permissions each release understands |

In the invitation exercise, three requests competed for one key in PostgreSQL. One created the invitation and two recovered it. With the pool exhausted, the host refused new work without a write. A timeout after dispatch can still hide a commit. Follow the [client recovery rules](decisions/004-contracts.md#client-recovery) before retrying.

## What independent authors learned

Two authors built warehouse pass services from the platform, guide and brief without the examples. One used a managed service and the other an existing server with a verified identity. A later requirement added a viewing permission and mandatory email. Both products recovered old passes without retroactive mail and rolled back new issuance when the queue refused the job. The trial ended at durable enqueue.

Both services originally queried the receipt table to calculate the mail deadline. The [winning change](building-a-service.md#recover-a-write-by-key) now receives the database time of receipt insertion. Both products kept the exact deadline through delayed enqueue and replay. The product still chooses the clock, the duration and which effects must succeed for the change to commit.

In a separate trial, authors gave a recipient temporary access to a private document. They started with an [importable operation](building-a-service.md#define-the-operation-first) in both a managed service and an existing host. The grant itself proved the original decision. A separate receipt would have duplicated that history. A bounded read handled ordinary queries. A host that selected the tenant inside a transaction kept that transaction in charge of its reads.

Changing the requirement exposed a release constraint. After an extension, the original key still recovered the grant ID and a fresh read showed the new deadline. Older readers could open the updated database yet still enforce the original deadline. Retire incompatible readers before accepting extensions and preserve the history needed for recovery. These trials establish behavior in the exercised products. They do not establish a development speed advantage.

Two pairs of authors then worked on a museum that keeps only the current hall name. One pair used the earlier guide and the other had the new [recovery examples](building-a-service.md#define-the-operation-first). Both first authors chose an explicit receipt command. After a later rename, the first key still returned the original edit ID and revision. A separate read showed the latest name.

Each second author changed access on the populated database. Viewers could recover their own edits and read the hall, while new edits still required an editor. Revoking all access hid both results. The old servers denied viewers, so every reader had to change before the museum could promise viewer access. Both pairs used a database owner for the exercise. The trials leave open how readily an author can provision separate roles from the product copy alone.

## Next steps

1. **Check typed receipt adoption.** Choose a product whose authorized result reconstructs the original intent. Observe whether a new author finds the typed command, rechecks replay access and keeps the confirmed ID when the next read fails.
2. **Check the release handoff.** Have an independent author provision a migrator and restricted runtime roles, then upgrade a populated database. Verify prior decisions and pending work under those roles. Compare setup, corrections and time to verified recovery separately for each host.
3. **Extend proven patterns.** Apply the same review to jobs, messaging, files, notifications and payments as products need them. Keep [one source copy per product](decisions/003-distribution.md). A separate module needs evidence that independent releases justify the compatibility cost.

Check the current source before starting a step. Keep a working API when a proposed change only moves complexity into setup. Report user-visible behavior, committed state and external effects separately, including what remains unverified.

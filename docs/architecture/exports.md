# Bounded background exports

Use the PostgreSQL export profile for one small, reproducible file per accepted run. The file represents the winning attempt's source snapshot. If the promise is an exact view at acceptance, materialize it then or retain the source version and read that version on every attempt. Large objects, external publication and irreversible effects need their own protocols.

## Choose the snapshot

* **One consistent report from PostgreSQL.** Use the read-only, repeatable-read snapshot adapter. Query through the supplied transaction for the whole report, including access to the source. The first statement establishes the snapshot and supplies its timestamp. A retry takes a fresh snapshot. Publication uses a separate, short write transaction.
* **An exact view at acceptance.** Capture the data or a stable source revision in the winning command transaction. Retain the values as well as the membership and ordering needed to reproduce the report. A timestamp or a list of mutable row identifiers alone cannot reconstruct past values.
* **A different source.** Supply a writer that owns consistency and reports the source time. An interrupted attempt starts over. Keep irreversible effects out of the writer.

## Assemble a service

* Install the receipt, River, application enqueue grants and export snapshots as numbered service migrations. Use the export command migration profile to verify all four. Keep one export profile per schema.
* Choose a queue, a structured filter, byte bound and lifetime. Each run retains its original lifetime. Validate the durable shape of the filter separately from current admission rules. The reader and worker must understand retained inputs. Migrate them before an incompatible change and account for restored backups.
* Attach the export command with the operation name, filter equality, a write-transaction permission lock and a read-only replay authorization check. Pass the authenticated owner, idempotency key and business filter. The command allocates a run identifier, locks permissions in the winning transaction, binds the operation and key privately to the run and commits the acceptance with the work. Supply a winner-only admission check for quotas or a rollout pause.
* If acceptance also requires a related job, enqueue it with the new run identifier in the supplied transaction. Only the winning command does this, after inserting the export and before commit. An error rolls back both jobs, the run and the receipt. Recovery never enqueues again. The product chooses the job and its contents. Leave external delivery to the worker.
* Authorize the original filter on replay with a read-only check on the supplied connection. Both a lookup and a concurrent loser verify the owned run and request binding before returning the original acceptance. Closed admission still allows recovery. Hold inconsistent records for reconciliation. Use the transaction-bound producer directly for a custom receipt or a different business transaction and preserve equivalent evidence.
* Register the worker with the same profile, a snapshot writer and a permission lock. Use the CSV adapter for buffered records. Other encoders must flush and report errors before returning. Finish row iteration and check its errors. Distinguish revoked access from temporary source failure. Lock the current grant again through publication.
* Default registration includes generation, periodic reconciliation and bounded cleanup. Tune concurrency against the worker pool and tune batch size and cadence against observed backlog. Use the same maintenance declaration on every other possible River leader, even if it executes a different queue.
* Supply a current access policy for status and download. Lock mutable grants in the read transaction or use a product query with stronger visibility. Expose a link only when both the file and permission are available. An expired file is gone even before cleanup. Keep the successful status and receipt.

## Release and recovery

Install schema and grants first. Test the previous writer and new worker against the same rows before switching leaders. Retain the queue, kinds, argument shape and one schedule during a mixed rollout. Use a maintenance window when readers cannot overlap. Revert to a previous binary only while it understands all retained inputs and decisions.

A worker computes the file outside the publication transaction. It then locks the current River attempt, checks permission and commits the export decision and queue completion together. A superseded or stopped attempt loses its right to publish, even if its file is ready. After an ambiguous commit the worker checks both records on the primary.

After an uncertain restore, keep the export API, executors and maintenance leaders stopped until the owner reconciles jobs, runs, receipts and revocations. Closing admission alone leaves existing jobs and cleanup active. A worker can consume previously queued maintenance as soon as it starts.

Recovery requires a working queue, a leader and an authoritative history. A temporarily locked job does not prove execution was lost. Each maintenance pass gets one attempt. The next scheduled pass picks up outstanding work. Install the product's single expected queue projection before the shared read-only export diagnostic view. Monitor pending age, job conflicts and cleanup delay separately. Keep filters and file contents out of diagnostics.

[Ticket export recovery](../operations/README.md#ticket-export-recovery) · [Building a service](../building-a-service.md)

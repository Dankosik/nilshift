# Bounded background exports

Use the PostgreSQL export profile for one small, reproducible file per accepted run. The file represents the winning attempt's source snapshot. If the promise is an exact view at acceptance, materialize it then or retain the source version and read that version on every attempt. Large objects, external publication and irreversible effects need their own protocols.

## Assemble a service

* Install the receipt, River, application enqueue grants and export snapshots as numbered service migrations. Use the export producer migration profile with receipt verification. Keep one export profile per schema.
* Choose a queue, validated filter, byte bound and lifetime. Each accepted run retains its lifetime. Add product constraints and foreign keys directly to the shared run table. The profile reads one input version, including during replay and download. Keep it compatible or migrate retained inputs before switching versions. Include restored backups in the migration plan.
* Attach the producer during API assembly. Authorize the requested filter, choose a run identifier and return only the public acceptance in the receipt. Submit the run in the command winner's transaction. Keep a request identity in the private input when separate requests can have identical filters.
* On replay check current permissions and verify the receipt against the owned run and its original input on the same connection. Return the original acceptance even while admission is closed. Hold inconsistent records for reconciliation.
* Register the worker with its snapshot query, encoder and permission lock. Read consistently, close rows and flush encoders before returning the source timestamp. Distinguish revoked permission from a transient source error. Recheck permission under a lock held through publication. Each other possible River leader must know the export kinds and schedule the same maintenance in the same queue.
* Supply a current access policy for status and download. Lock mutable grants in the read transaction or use a product query with stronger visibility. Expose a link only when both the file and permission are available. An expired file is gone even before cleanup. Keep the successful status and receipt.

## Release and recovery

Install schema and grants first. Test the previous writer and new worker against the same rows before switching leaders. Retain the queue, kinds, argument shape and one schedule during a mixed rollout. Enable expiration last, after compatibility and history checks. Revert to a previous binary only while it understands all retained inputs and decisions.

A worker computes the file outside the publication transaction. It then locks the current River attempt, checks permission and commits the export decision and queue completion together. A superseded or stopped attempt loses its right to publish, even if its file is ready. After an ambiguous commit the worker checks both records on the primary.

Recovery requires a working queue, a leader and an authoritative history. Suspend automatic finalization and byte cleanup after an uncertain restore until the owner reconciles jobs, runs, receipts and revocations. A temporarily locked job does not prove execution was lost. Each maintenance pass gets one attempt. The next scheduled pass picks up outstanding work. Monitor pending age, job conflicts and cleanup delay separately. Keep filters and file contents out of diagnostics.

[Ticket export recovery](../operations/README.md#ticket-export-recovery) · [Building a service](../building-a-service.md)

# Bounded background exports

Use PostgreSQL exports for one small, reproducible file per run. The file reflects the winning attempt's snapshot. For exact acceptance-time views, capture data or retain and reread that version on every attempt. Large objects, external publication and irreversible effects need separate protocols.

## Choose the snapshot

* **Consistent report.** Query through the supplied read-only repeatable-read transaction, including source access. The first statement fixes snapshot and timestamp. Retries take new snapshots. Publish in a separate short write transaction.
* **Acceptance-time view.** Capture data or a stable revision in the winning command transaction. Retain values, membership and order. Timestamps or mutable row IDs alone cannot recover past values.
* **Other sources.** The writer owns consistency and reports source time. Interrupted attempts restart. Exclude irreversible effects.

## Assemble a service

* Migrate receipts, River, application enqueue grants and export snapshots in sequence. Verify all four with the export command profile. Use one profile per schema.
* Choose queue, structured filter, byte limit and lifetime. Preserve each run's lifetime. Validate stored filter shape separately from admission. Readers and workers must understand retained inputs. Migrate before incompatible changes and account for restores.
* Configure operation name, filter equality, write permission lock and read-only replay check. Pass authenticated owner, key and business filter. The command allocates a run ID, locks permissions in the winning transaction, privately binds operation and key to run and commits acceptance with work. Apply quota or pause checks only to winners.
* If acceptance also requires a related job, enqueue it with the new run identifier in the supplied transaction. Only the winning command does this, after inserting the export and before commit. An error rolls back both jobs, the run and the receipt. Recovery never enqueues again. The product chooses the job and its contents. Leave external delivery to the worker.
* On replay authorize the original filter read-only on the supplied connection. Both lookup hits and insert losers verify ownership and binding before returning original acceptance even under closed admission. Hold inconsistencies for reconciliation. For custom receipts or transactions use the transaction-bound producer and preserve equivalent evidence.
* Register the same profile, snapshot writer and permission lock. Use the buffered CSV adapter or flush other encoders and report errors before returning. Complete and check row iteration. Distinguish revocation from temporary failure. Relock grants through publication.
* Default registration covers generation, periodic reconciliation and bounded cleanup. Size concurrency for worker pools and tune batches and cadence to measured backlog. Share maintenance declarations across all potential River leaders regardless of queue.
* Check current access for status and download. Lock mutable grants during reads or use stronger visibility. Link only authorized, available files. Treat expired files as gone before cleanup. Preserve successful status and receipt.

## Release and recovery

Install schema and grants first. Test previous writer and new worker on shared rows before leader changes. Preserve queue, kinds, argument shape and one schedule during overlap. Require downtime for incompatible readers. Roll back only to binaries understanding all retained inputs and decisions.

Compute files outside publication transactions. Lock the current River attempt, check permission and commit decision with queue completion. Stopped or superseded attempts cannot publish even finished files. Check both records on the primary after uncertain commits.

After uncertain restores stop API, executors and maintenance leaders until owners reconcile jobs, runs, receipts and revocations. Admission pauses leave jobs and cleanup active. Queued maintenance can run immediately on startup.

Recovery needs a working queue, leader and authoritative history. Temporary job locks cannot prove loss. Maintenance tries once per pass and resumes outstanding work next time. Install the product's single expected queue projection before shared read-only export diagnostics. Monitor pending age, job conflicts and cleanup delay separately. Exclude filters and file contents.

[Ticket export recovery](../operations/README.md#ticket-export-recovery) · [Building a service](../building-a-service.md)

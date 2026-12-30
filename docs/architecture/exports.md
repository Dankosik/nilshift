# Bounded background exports

Each PostgreSQL export produces one small reproducible file from the winning snapshot. Large objects, external publication and irreversible effects need separate protocols.

## Choose the snapshot

* **Consistent report.** Use the supplied read-only repeatable-read transaction for data and access. First statement sets snapshot and time. Retry takes a new snapshot. Publish separately in a short transaction.
* **Acceptance-time view.** Capture values, membership and order or a stable revision at acceptance. Reuse on every attempt. Timestamps and mutable IDs cannot reconstruct values.
* **Other sources.** Writers ensure consistency and restart interrupted attempts without irreversible effects.

Report when the publishing attempt read the snapshot, between run creation and publication. A retained revision can be older. Keep its original date or revision in the product data when it matters to the reader.

## Assemble a service

1. Migrate and verify receipts, River, application enqueue grants and exports in sequence under one command profile per schema.
2. Choose queue, byte bound, lifetime and structured filter. Preserve original lifetimes. Validate stored shape separately from admission. Migrate incompatible retained inputs before reader or worker changes, accounting for restores.
3. Configure operation, filter equality, permission lock and replay check. Pass authenticated owner, key and filter. Only winners check admission and quota, lock grants and bind operation and key privately to the new run ID. After inserting the export, enqueue any required product job and payload with that ID in the supplied transaction. Failure rolls back both jobs, run and receipt. Replay never enqueues again. Workers handle external delivery.
4. On a hit or lost race, recover the run ID from the saved response. Load the owner's run and verify the operation and key. Authorize the run's filter on the supplied connection before decoding receipt intent. Revocation hides both success and conflict even with an unreadable intent. Require the stored intent to agree with the run before comparing the new filter. Reconcile missing or inconsistent evidence.
5. Register matching worker profile, snapshot writer and grant lock. Check row iteration and errors. Use buffered CSV or flush other encoders before return. Separate revocation from temporary failures. Relock through publication.
6. Default generation, reconciliation and bounded cleanup share maintenance declarations across all River leaders. Size concurrency for pools and tune batches and cadence to measured backlog.
7. For status and download check current access under grant locks or stronger visibility. Link only authorized available files. Expiry ends access before cleanup. Preserve success and receipt.

Custom transactions use the transaction-bound producer. For unbound runs the product must verify access and the receipt link independently. A filter match alone cannot establish either. Command-bound runs require the full replay check.

## Release and recovery

Install schema and grants first. Test previous writer and new worker on shared rows before leader changes. Preserve queue, kinds, argument shape and one schedule during overlap. Require downtime for incompatible readers. Roll back only to binaries understanding all retained inputs and decisions.

The shared export migration check verifies columns, defaults, keys, index names and runtime access. Verify the constraints on stored input, state transitions and cleanup separately after repairs or restores. Migration history alone cannot detect a changed table constraint.

Compute files outside publication transactions. Lock the current River attempt, check permission and commit decision with queue completion. Stopped or superseded attempts cannot publish even finished files. Check both records on the primary after uncertain commits.

After uncertain restores stop API, executors and maintenance leaders until owners reconcile jobs, runs, receipts and revocations. Admission pauses leave jobs and cleanup active. Queued maintenance can run immediately on startup.

Recovery needs a working queue, leader and authoritative history. Temporary job locks cannot prove loss. Maintenance tries once per pass and resumes outstanding work next time. Install the product's single expected queue projection before shared read-only export diagnostics. Monitor pending age, job conflicts and cleanup delay separately. Exclude filters and file contents.

### Retrying an exhausted export

Failure stays final by default. Replaying acceptance returns the original ID. Retrying only the River job after reconciliation can complete it without producing a file because generation requires a pending run.

A product may explicitly approve another attempt on the same unpublished run. First fix the cause and remove incompatible workers. Verify the owner's original receipt and intent. A fresh snapshot may include changed data. If the product promises the original view, decline recovery unless the worker can still read the exact retained revision. Tickets keeps its existing final failure policy.

Use a trusted maintenance caller with a deadline. Identify the owner, export, original job and reviewed attempt. The worker locks the failed run and matching discarded generation job, restores the filter and checks current permission. In that transaction the product must authorize the repair and record who approved it, the previous failure and the snapshot policy. Rejecting the repair rolls everything back. Keep external effects out of this decision.

Only exhaustion qualifies. Recovery makes the same run pending and grants its job one more attempt. It preserves the input, lifetime, receipt and related jobs, including acceptance mail. Normal publication checks permission again. After an uncertain commit or conflicting retry, inspect the decision and both rows on the primary. A later exhaustion needs a new review. Never reopen a successful run after expiry or cleanup.

[Ticket export recovery](../operations/README.md#ticket-export-recovery) · [Building a service](../building-a-service.md)

# Recover missing webhook deliveries

[Operations](README.md) · [Accepted work](webhook-redrive.md) · [Independent restore](restore.md)

Use this procedure for the isolated Stripe test account and single-recipient Invitations profile. A missing notification leaves the outcome unknown. It never authorizes another charge, another invitation or release of a reservation.

## Establish continuity first

1. Assign an incident owner and record the affected product, database, account, environment, subscription and half-open UTC outage interval. Start with the last known good delivery and end after intake is healthy. Preserve a restricted list of unresolved local IDs, the provider history covered, gaps in that coverage and the next check for each item.
2. Compare database timelines, restore and failover records, surviving facts, queue history and dependent decisions with the owner. The recovery operations require explicit confirmation of intact history for that source and interval. The local database alone cannot establish continuity after rollback.
3. On missing evidence or divergent histories **stop ordinary recovery**. Report the interval to the incident lead and follow [Independent restore](restore.md). Fence writers, execution, reconciliation, replay, redrive, publication and consumers. If Inventory acted, recover original payment decision, publication ID and bytes. Recover original delivery IDs and bindings before considering mail. Require owner verification before resuming.

## Investigate a single object

Use the protected product recovery operations with the existing worker database role and a bounded context. Keep diagnostics read-only. Keep raw messages, addresses, payloads, provider responses, signatures and keys out of logs and incident reports.

* **Known event.** Supply the original event ID from the verified account and subscription (signed message ID for Resend). Existing receipts redirect to [accepted work](webhook-redrive.md) by local ID. Otherwise prefer provider replay to the original endpoint with current signatures and normal freshness checks. Use provider dashboard or official SDK for [Resend history](https://resend.com/docs/api-reference/webhooks/list-events) and [replay](https://resend.com/docs/api-reference/webhooks/replay-event). Never repost copied history as new.
* **Stripe.** Inspect payment and reservation in the [settlement backlog](README.md#overdue-payments). Preserve live jobs and polling windows even after dispatch expiry. Allow ordinary inquiry for overdue undisputed payments without active execution. After interruption or inconclusive results request targeted reconciliation by original payment ID in the same test profile. Run the inquiry worker for the declared mode. Verify fact, required publication and Inventory decision separately. Escalate missing intent bindings to Payments.
* **Resend.** Match the authorized attempt to the original subscription and delivery identity. Use [Resend replay](https://resend.com/docs/webhooks/retries-and-replays) for a missing acceptance or delivery event while it is retained. A delivery event can establish both facts. If no matching event is available, leave the result unknown and escalate to the product owner. Never manufacture a binding or repeat a send to fill a gap.

Grant diagnostic readers the restricted Resend delivery view installed alongside gaps. Filter by source and delivery ID for local decision, binding, arrival and hold even after closure. Use delivery ID as webhook receipt reference for linked decisions. Recover unprocessed or unbound notifications missing that reference by original event ID.

Stripe status-only reconciliation leaves the event identifier empty. It creates no receipt. A late signed POST still goes through normal intake and converges on the same local fact.

Before queueing targeted gap inquiries, verify that every eligible Payments reconciliation worker rechecks the deadline and absence of live settlement work at execution. Keep older workers stopped while these jobs can still be claimed or retried. They can mistake a gap inquiry for a manual override and interrupt a newly opened polling window.

## Resume an interrupted range

1. Enumerate retained history in the affected source, covering every page in the recorded interval. [Stripe Events](https://docs.stripe.com/api/v2/core/events/list) supports creation-time and event-type filters with limited history. Check both subscribed types. Check the original Resend endpoint for failed and successful deliveries and re-enable it if disabled. Record exact intervals outside available history.
2. Cross-check all open objects created or authorized before interval end, including pre-outage objects. Inspect processing and uncertain payments, review markers, active jobs and missing effects in the read-only Payments saga view. Filter Resend gaps by configured source and authorization time. Count missing facts and holds separately. Conflicting send replies can leave holds after delivery. Preserve the fact and refer holds to Invitations. Candidates may lack events.
3. Work one ID at a time within provider limits. Preserve the outstanding IDs and the last verified page boundary outside the affected database. On interruption, API failure or uncertain commit, reread authoritative facts, receipts and both backlogs. Repeat the overlapping interval with the same IDs. A queued inquiry or a successful HTTP response alone cannot close an item.
4. Report counts and oldest unresolved age per source. Recheck outstanding work after the backlog drains. Hand unprovable intervals, disputed evidence and remaining IDs to the responsible product owner. Never infer complete historical coverage from an empty backlog.

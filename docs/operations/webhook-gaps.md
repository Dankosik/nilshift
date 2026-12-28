# Recover missing webhook deliveries

[Operations](README.md) · [Accepted work](webhook-redrive.md) · [Independent restore](restore.md)

Use this procedure for the isolated Stripe test account and single-recipient Invitations profile. A missing notification leaves the outcome unknown. It never authorizes another charge, another invitation or release of a reservation.

## Establish continuity first

1. Assign an incident owner and record the affected product, database, account, environment, subscription and half-open UTC outage interval. Start with the last known good delivery and end after intake is healthy. Preserve a restricted list of unresolved local IDs, the provider history covered, gaps in that coverage and the next check for each item.
2. Compare database timelines, restore and failover records, surviving facts, queue history and dependent decisions with the owner. The recovery operations require explicit confirmation of intact history for that source and interval. The local database alone cannot establish continuity after rollback.
3. If evidence is missing or histories diverge, **stop ordinary recovery**. Report the affected interval to the incident lead and follow [Independent restore](restore.md). Fence writers, execution, reconciliation, replay, redrive, publication and consumers. Recover the original payment decision and publication identity and bytes if Inventory already acted. Recover each original delivery ID and binding before considering mail work. Resume only after the owners verify consistency.

## Investigate a single object

Use the protected product recovery operations with the existing worker database role and a bounded context. Keep diagnostics read-only. Keep raw messages, addresses, payloads, provider responses, signatures and keys out of logs and incident reports.

* **Known event.** Supply the original provider event identifier from the verified account and subscription. For Resend this is the signed message identifier. An existing receipt redirects to [accepted work](webhook-redrive.md) with its local ID. Otherwise prefer provider replay to the original endpoint with current signatures and normal freshness checks. Use the provider dashboard or official SDK for [Resend history](https://resend.com/docs/api-reference/webhooks/list-events) and [replay](https://resend.com/docs/api-reference/webhooks/replay-event). Never post copied history as a new event.
* **Stripe.** Inspect the payment and its reservation in the [settlement backlog](README.md#overdue-payments). Leave live jobs and the original polling window alone. An expired dispatch deadline can coexist with ongoing polling. For an overdue, undisputed payment with no active execution, allow the ordinary scan to inquire. After interruption or an inconclusive result, request a targeted reconciliation for the original payment ID in the same test profile. Run the inquiry worker for the declared settlement mode. Verify the fact, required publication and Inventory decision separately. Escalate a missing intent binding to Payments.
* **Resend.** Match the authorized attempt to the original subscription and delivery identity. Use [Resend replay](https://resend.com/docs/webhooks/retries-and-replays) for a missing acceptance or delivery event while it is retained. A delivery event can establish both facts. If no matching event is available, leave the result unknown and escalate to the product owner. Never manufacture a binding or repeat a send to fill a gap.

For a single tracked email, use the restricted Resend delivery view installed alongside the gaps view. Include the new view in the diagnostic reader grants. Filter by source and delivery ID to see the local decision, binding, arrival and hold even after the gap closes. Use the same delivery ID as the reference in the webhook receipt view for linked decisions. An unprocessed or unbound notification can lack that reference. Use its original event identifier for recovery.

Stripe status-only reconciliation leaves the event identifier empty. It creates no receipt. A late signed POST still goes through normal intake and converges on the same local fact.

Before queueing targeted gap inquiries, verify that every eligible Payments reconciliation worker rechecks the deadline and absence of live settlement work at execution. Keep older workers stopped while these jobs can still be claimed or retried. They can mistake a gap inquiry for a manual override and interrupt a newly opened polling window.

## Resume an interrupted range

1. Enumerate retained history in the affected source, covering every page in the recorded interval. [Stripe Events](https://docs.stripe.com/api/v2/core/events/list) supports creation-time and event-type filters with limited history. Check both subscribed types. Check the original Resend endpoint for failed and successful deliveries and re-enable it if disabled. Record exact intervals outside available history.
2. Cross-check all still-open objects created or authorized before the end, including those predating the outage. In the read-only Payments saga view inspect processing and uncertain payments, review markers, active jobs and missing effects. In the Resend gaps view filter by the configured source and authorization time. Count missing delivery facts separately from holds. A conflicting send response can leave a hold after confirmed delivery. Preserve the fact and refer the hold to Invitations for review. A candidate may have no corresponding event.
3. Work one ID at a time within provider limits. Preserve the outstanding IDs and the last verified page boundary outside the affected database. On interruption, API failure or uncertain commit, reread authoritative facts, receipts and both backlogs. Repeat the overlapping interval with the same IDs. A queued inquiry or a successful HTTP response alone cannot close an item.
4. Report counts and oldest unresolved age per source. Recheck outstanding work after the backlog drains. Hand unprovable intervals, disputed evidence and remaining IDs to the responsible product owner. Never infer complete historical coverage from an empty backlog.

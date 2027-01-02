# Recover missing webhook deliveries

[Operations](README.md) · [Accepted work](webhook-redrive.md) · [Independent restore](restore.md)

In isolated Stripe test payments and tracked single-recipient Resend mail, missing notices leave outcomes unknown. Never infer permission to recharge, resend or release reservations.

## Establish continuity first

1. Record owner, product, database, account, environment, subscription and half-open UTC interval from last good delivery through intake recovery. Restrict unresolved IDs, provider coverage, gaps and next checks per item.
2. Explicitly confirm continuity per source and interval with the owner using timelines, restores, failovers, facts, jobs and dependent decisions. Local data cannot prove continuity after rollback. A missing notification alone does not require a restore.
3. **Stop ordinary recovery** if local history for this source and interval is unverified or divergent. Notify the incident lead and follow [Independent restore](restore.md). Fence writers, execution, reconciliation, replay, redrive, publication and consumption. If a downstream reservation consumer acted, recover the original payment decision, publication ID and bytes. Restore delivery IDs and bindings before mail. Require owner verification before restart.

## Investigate a single object

Use protected recovery operations under the worker database role and a deadline. Keep diagnostics read-only. Exclude messages, addresses, payloads, replies, signatures and keys from logs and reports.

* **Known event.** Supply verified account, subscription and original event ID (signed message ID for Resend). Receipts redirect by local ID to [accepted work](webhook-redrive.md). Otherwise request provider replay to the original endpoint with current signatures and normal freshness checks. Use dashboard or official SDK for [Resend history](https://resend.com/docs/api-reference/webhooks/list-events) and [replay](https://resend.com/docs/api-reference/webhooks/replay-event). Never repost copied history.
* **Stripe.** Inspect payment and reservation in [settlement backlog](README.md#overdue-payments). Preserve live jobs and polling after dispatch expiry. Allow ordinary inquiry for overdue undisputed payments without active execution. After interruption or uncertainty target the original payment ID in the same test profile and declared mode. Verify fact, publication and downstream reservation decision separately. Escalate missing bindings to the payment service owner.
* **Resend.** Match authorized attempt, subscription and delivery ID. Use [Resend replay](https://resend.com/docs/webhooks/retries-and-replays) for retained events. Delivery can prove acceptance too. Otherwise escalate unknown results without inventing bindings or resending.

Grant diagnostic readers the restricted Resend delivery view alongside gaps. Filter by source and delivery ID for decision, binding, arrival and hold even after closure. Use delivery ID as linked receipt reference or original event ID when unbound or unprocessed.

Stripe status-only inquiries omit event IDs and create no receipts. A late signed POST still converges on the same fact through normal intake. Before targeted inquiries require every eligible worker to recheck deadline and absence of live settlement work at execution. Fence old workers through retries to prevent mistaken overrides interrupting new polling.

## Resume an interrupted range

1. Read every retained page for the interval. Filter [Stripe Events](https://docs.stripe.com/api/v2/core/events/list) by creation time and both subscribed types. Check failed and successful deliveries on the original Resend endpoint and re-enable if needed. Record exact uncovered intervals.
2. Check open objects created or authorized before interval end, including earlier objects. Inspect processing, uncertainty, review, jobs and missing effects in the read-only payment saga view. Filter Resend gaps by source and authorization time. Count missing facts and holds separately. Preserve delivery facts despite conflicting replies and refer holds to the mail owner. Some candidates lack events.
3. Process IDs individually within provider limits. Store outstanding IDs and last verified page boundary outside the affected database. After interruption, API failure or uncertainty reread facts, receipts and both backlogs. Repeat overlapping intervals with original IDs. Queued inquiries and HTTP success cannot close items alone.
4. Report counts and oldest unresolved age per source. Recheck after drain. Escalate unverified periods, disputes and remaining IDs to owners. Empty backlogs cannot prove historical coverage.

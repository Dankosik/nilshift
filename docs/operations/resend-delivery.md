# Confirming Resend delivery to one recipient

Use ordinary mail when the product only needs queue or provider acceptance and can tolerate the [conservative submission window](README.md#mail-acceptance-and-duplicate-risk). Enable local tracking for recovery from signed events, local request comparison or evidence of delivery to one recipient's server. Reading a message, bulk mail and SMTP fall outside this guarantee.

## Enable tracking

1. Keep the existing transactional mail producer. Give each new business request its own delivery identity. The product still decides who may receive the message, whether sending is still allowed, which template and inputs to use, and when permission expires.
2. Extend the product's migration history with snapshots for delivery evidence, signed receipts and operator recovery. Use the tracking profile to verify both runtime roles. Keep old migrations intact. Existing tracking installations also need an additive migration for request evidence and the worker's permission to insert it.
3. Configure one stable source per account, environment and subscription. Install the same versioned comparison keys on the API and worker. Retain all versions needed to compare outstanding requests and late events. Rotate signing secrets independently.
4. Prepare the subscription before opening network connections. Mount exactly one signed POST beside the protected API. Give it only verification secrets, comparison keys and application database access. A user token cannot authenticate a delivery notice.
5. Start the tracked local worker for mail and receipt jobs with existing source checks and transactional preparation. Drain old senders before tracked submission. Reconcile unresolved submissions before switching profiles. First tracking authorization cannot date prior key use. Preserve original job IDs and deadlines across restarts and rollbacks.

## Use the result

Append optional acceptance or tracked status projections after their schemas. Replace acceptance projections when enabling tracking. Grant application reads of delivery keys and status facts. Keep addresses, comparison evidence and provider IDs private. Check access at startup and readiness. Authorize the business object before delivery key lookup. Distinguish missing rows from pending delivery.

Show local execution, recorded acceptance, arrival at the recipient’s server and holds separately. A late event can confirm delivery after cancellation. A hold can coexist with a delivery fact. Historical delivery evidence may lack a timestamp. An absent confirmation leaves the external result unknown.

Grant and check only required worker permissions. Run first-delivery actions with fact creation. Failure rolls back effect and receipt decision together. Actions may rerun after rollback. Queue external work transactionally or use an outbox. Recheck eligibility even for late events. Deploy identical actions to all eligible workers before traffic. Reconcile pre-existing facts separately.

## Provider permissions and trust

Give the worker a [sending key](https://resend.com/docs/dashboard/api-keys/permissions) restricted to the approved domain. Keep verification secrets at intake. The worker and recovery tool need no provider read credentials.

Subscribe to [email.sent](https://resend.com/docs/webhooks/emails/sent) and [email.delivered](https://resend.com/docs/webhooks/emails/delivered). The sender's response and either signed event can establish the same association between an authorized attempt and a provider email. Only delivery confirms arrival at the recipient's mail server. Events can arrive in either order. Later acceptance cannot erase delivery or undo a local cancellation.

Use this profile only where all senders that can attach the product's delivery tags are trusted. A signature authenticates the provider event. The tag is supplied by the sender. To establish a new association, a notification must identify the authorized attempt by tag and match its source and single recipient. An existing association can identify an untagged notification. Conflicting evidence requires review.

## Handle uncertainty

The worker records the recipient and request evidence before sending. A retry requires the same parameters and delivery key within both the business deadline and the [provider's deduplication window](https://resend.com/docs/dashboard/emails/idempotency-keys), measured conservatively from initial authorization. If a legacy attempt lacks request evidence, suspend automatic resend and reconcile the original delivery. Never switch transports to resolve uncertainty.

After a lost reply, wait for a signed event or an eligible retry of the original request. A missing event leaves the result unknown. Use [receipt recovery](webhook-redrive.md) for accepted events and [provider replay](webhook-gaps.md) for missing notifications. Preserve original identities and verify local history before resuming after an [independent restore](restore.md).

## Upgrade an existing subscription

Drain old workers and remove lookup settings and credentials from the new worker configuration. Deploy readers for both event types before enabling the additional subscription event. Keep compatible readers while any such receipts remain open, including during rollback. Review older held attempts with their original receipts. Do not clear holds or issue a fresh send to resolve uncertainty.

# Confirming Resend delivery to one recipient

Use ordinary local mail when the product only needs to know that a message entered the queue or that Resend accepted it. Enable tracking when the product needs evidence of delivery to one recipient's server. Reading a message, bulk mail and SMTP fall outside this guarantee.

## Enable tracking

1. Keep the existing transactional mail producer. Give each new business request its own delivery identity. The product still decides who may receive the message, whether sending is still allowed, which template and inputs to use, and when permission expires.
2. Extend the product's migration history with snapshots for delivery evidence, signed receipts and operator recovery. Use the tracking profile to verify both runtime roles. Keep old migrations intact. Existing tracking installations also need an additive migration for request evidence and the worker's permission to insert it.
3. Configure one stable source per account, environment and subscription. Install the same versioned comparison keys on the API and worker. Retain all versions needed to compare outstanding requests and late events. Rotate signing secrets independently.
4. Prepare the subscription before opening network connections. Mount exactly one signed POST beside the protected API. Give it only verification secrets, comparison keys and application database access. A user token cannot authenticate a delivery notice.
5. Start the tracked local worker with the product's existing source access check and transactional preparation. It processes both mail and receipt jobs. Drain the previous sender before enabling new tracked submissions. Preserve the earlier job identities and deadlines through restarts and rollbacks.

## Separate provider permissions

Use a sending key restricted to the approved domain. Provision a different credential file for lookups. By default the worker reads from the same provider endpoint. A separate HTTPS endpoint and trust roots can route lookups through a restricted gateway.

[Resend's API key permissions](https://resend.com/docs/dashboard/api-keys/permissions) provide sending or full access. A sending key cannot retrieve a message. For enforced read-only access, keep the full-access credential behind a gateway that allows only retrieval in the approved account. Separate file paths and a lookup-only application interface cannot enforce provider permissions. Give recovery operators access to that lookup path and the dedicated database role. Keep provider execution credentials out of operator tools.

## Handle uncertainty

The worker records the recipient and request evidence before sending. A retry requires the same parameters and delivery key within both the business deadline and the [provider's deduplication window](https://resend.com/docs/dashboard/emails/idempotency-keys), measured conservatively from initial authorization. If a legacy attempt lacks request evidence, suspend automatic resend and reconcile the original delivery. Never switch transports to resolve uncertainty.

An early notice can wait for the sender's receipt. If the receipt never arrives, verification can use the signed delivery tag and a matching provider lookup. Contradictions hold affected deliveries for review. Keep any earlier confirmed fact. A status lookup alone cannot supply an exact delivery time.

Use [receipt recovery](webhook-redrive.md) for accepted events and [gap reconciliation](webhook-gaps.md) for missing history. Check both the provider and local records before resuming after an independent restore. Never infer that a message was unsent from an empty queue.

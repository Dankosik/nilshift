# Confirming Resend delivery to one recipient

Ordinary mail suffices for queue or provider acceptance within the [conservative submission window](README.md#mail-acceptance-and-duplicate-risk). Track locally for signed recovery, request comparison or single-recipient server delivery. Exclude read receipts, bulk mail and SMTP.

## Enable tracking

1. Keep the transactional producer. Assign one delivery ID per new business request. Preserve it across retries. A deliberate resend gets a new ID. Define recipient, eligibility, template, inputs and expiry.
2. Append evidence, signed receipt and recovery migrations. Verify both roles with the tracking profile. Existing installations must append request evidence and worker insert grants. Preserve history.
3. Fix the source per account, environment and subscription. Share versioned comparison keys across API and worker through outstanding requests and late events. Rotate signing secrets independently.
4. Prepare before connecting. Mount one signed POST beside the protected API with only verification secrets, comparison keys and application database access. User tokens cannot authenticate notifications.
5. Drain previous senders and reconcile open submissions before switching. First tracked authorization cannot date prior key use. Run both queues with existing source checks and transactional preparation. Preserve job IDs and deadlines across restart and rollback.

## Use the result

Append status projections after their schemas. Replace acceptance projections when enabling tracking. Grant application reads of keys and facts only. Verify grants on startup and readiness. Authorize the business object before lookup. Hide addresses, comparison evidence and provider IDs.

Distinguish missing rows, pending work, acceptance, server delivery and holds. Delivery may arrive after cancellation, lack a historical timestamp or coexist with a hold. Missing confirmation means unknown outcome.

When the sender records a result, it counts the attempt and links the job even if a signed event confirmed acceptance first. A lost reply after that confirmation does not require another send. Interrupted workers can leave incomplete counts. Review conflicting replies even when delivery is already confirmed.

Deploy identical first-delivery actions on all eligible workers before traffic. Grant and verify only required rights. Recheck eligibility even on late events. Commit actions with facts and receipt decisions. Rollback permits rerun. Queue external work transactionally or use an outbox. Reconcile older facts separately.

## Provider permissions and trust

Restrict the worker's [sending key](https://resend.com/docs/dashboard/api-keys/permissions) to the approved domain. Only intake needs verification secrets. Workers and recovery tools need no provider read credentials.

Subscribe to [email.sent](https://resend.com/docs/webhooks/emails/sent) and [email.delivered](https://resend.com/docs/webhooks/emails/delivered) in either order. Send replies or either signed event can bind an attempt to provider email. Only delivery confirms arrival. Late acceptance cannot undo delivery or cancellation.

Use tracking only if every sender able to set the product's delivery tags is trusted. The provider signs the event, but the sender chooses the tag. Require matching authorized attempt tag, source and single recipient for new bindings. Existing bindings may identify untagged notices. Review conflicts.

## Handle uncertainty

Record recipient and request evidence before sending. After lost replies await signed events or retry identical parameters and key within both business deadline and [provider's deduplication window](https://resend.com/docs/dashboard/emails/idempotency-keys) measured from first authorization. Reconcile legacy attempts lacking evidence without automatic retry. Never switch transports to resolve uncertainty.

Use [receipt recovery](webhook-redrive.md) for accepted events and [provider replay](webhook-gaps.md) for missing ones. Preserve identities and verify local history before resuming after [independent restore](restore.md).

## Upgrade an existing subscription

Drain old workers and remove lookup configuration and credentials. Deploy readers for both event types before extending subscriptions. Maintain compatibility through rollback until receipts close. Review older holds against original receipts without clearing holds or resending to resolve uncertainty.

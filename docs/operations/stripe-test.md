# Run one payment against a Stripe test account

Use the isolated test profile for a single reservation, one fixed test card and automatic capture. A product supplies the authenticated owner, unique reservation, immutable price, currency and deadline. It decides when to release the reservation and who can resolve a dispute. Partial capture, customer actions, refunds and live credentials require separate agreements and settlement rules.

## Assemble the roles

Choose local settlement or event publication when preparing the database. Keep the migration history, account and settlement mode fixed. Run the migrator separately, record the approved test account and verify the grants before enabling workers. Use a distinct test database and credentials from the ordinary payments profile.

| Process | Authority and responsibility |
| --- | --- |
| Product API | Validate the reservation and price, then accept the payment and enqueue its initial work in the winning command transaction. Keep provider credentials outside the API and queue. |
| Executor | Use a restricted test key for account verification, intent creation, confirmation and inquiry. Persist the intent binding before authorizing confirmation. |
| Inquiry worker | Use a separate read-only test key. Reconcile overdue or explicitly selected payments against their original intent. |
| Signed endpoint | Prepare the subscription verifier before opening the database. Serve only the exact signed POST on dedicated HTTPS with bounded requests. Keep probes private. The endpoint needs its signing secrets and intake grants. |
| Notice worker | Use a read-only test key to verify current status. The signed notification identifies an intent. Only the verified status and matching local terms can settle it. |
| Event relay | In event mode, verify the recorded publication against its payment fact before sending it. Give the relay broker access and keep Stripe credentials out of the process. |

Use the same settlement mode for every process. Event mode requires a product encoder for the selected outcome. Deploy compatible readers before the first new job. Any eligible leader must maintain the reconciliation schedule while each process executes only its own queue. Check that the selected workers can read bindings and cannot replace or remove them. Provision actual provider permissions separately. Account verification alone cannot attest to the scope of a restricted key.

## Respond to interruption

Creation and confirmation use different stable identities. A lost creation reply allows the same unconfirmed creation only within its original deadline and deduplication window. After confirmation is authorized, recovery only reads the intent, even if the executor stopped before sending. A missing result or a request for customer action keeps the reservation under review.

The direct response, status inquiry and notice worker share one settlement decision. A conflicting charge before settlement holds the reservation. A conflict after settlement preserves the fact and its publication for investigation. Keep receipt, binding, job and decision history through the full replay and restoration horizon.

For an [accepted notification](webhook-redrive.md), review its durable receipt with the authorized operator. For a [gap](webhook-gaps.md), verify continuity and the affected interval before requesting a targeted inquiry. On rollback suspend new work and preserve compatible readers. If histories differ, follow [independent restore](restore.md) before resuming execution or publication.

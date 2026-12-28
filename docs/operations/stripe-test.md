# Run one payment against a Stripe test account

Use the isolated test profile for a single reservation, one fixed test card and automatic capture. A product supplies the authenticated owner, unique reservation, immutable price, currency and deadline. It decides when to release the reservation and who can resolve a dispute. Partial capture, customer actions, refunds and live credentials require separate agreements and settlement rules.

## Assemble the roles

Choose local settlement or event publication when preparing the database. Keep the migration history, account and settlement mode fixed. Run the migrator separately, record the approved test account and verify the grants before enabling workers. Use a distinct test database and credentials from the ordinary payments profile.

| Process | Authority and responsibility |
| --- | --- |
| Product API | Validate the reservation and price, then accept the payment and enqueue its initial work in the winning command transaction. Keep provider credentials outside the API and queue. |
| Executor | Use a restricted test key for account verification, intent creation, confirmation and inquiry. Persist the intent binding before authorizing confirmation. |
| Inquiry worker | Use a separate read-only test key. Reconcile overdue or explicitly selected payments against their original intent. |
| Signed endpoint | Use the dedicated receiver with signing secrets and the webhook login. It prepares the verifier before opening the database, bounds requests and serves only the signed POST over HTTPS. Keep probes private. |
| Notice worker | Use a read-only test key to verify current status. The signed notification identifies an intent. Only the verified status and matching local terms can settle it. |
| Event relay | In event mode, use the Stripe relay with the product publication contract. It checks the stream, original job and message digest against the payment fact before the product verifies the event content. Give the relay broker access and keep Stripe credentials out of the process. |

Configure a [thin event destination](https://docs.stripe.com/webhooks/migrate-snapshot-to-thin-events) for the test account itself. Subscribe to `v1.payment_intent.processing` and `v1.payment_intent.succeeded` at `POST /webhooks/stripe`. A snapshot payload or a connected-account context is incompatible. The receiver selects the payments subscription. During key rotation, allow both signing secrets until deliveries signed with the old one have drained.

## Separate public intake from payment commands

For a new database, provision the application, worker and webhook logins listed in the migration plan. Give each process only its own credentials. The webhook login reads the fixed account, records receipts and conflicts, and can access only webhook jobs in the shared queue table. The application login creates payments and has no access to the signed receipts.

For an existing test database, provision `paystripe_webhook` with the same connection, schema usage and search path settings as the application login, without role memberships or payment grants. Drain the old public endpoint before running the migration. It moves receipt permissions and restricts queue access while preserving accepted work. Start the new receiver with its own login, verify a signed delivery and a duplicate, and confirm the worker can finish the original job. Keep the receiver suspended if the checks fail. Roll back only to a receiver compatible with the restricted login. Preserve the grants and reconcile any delivery gap before resuming.

Use the same settlement mode for every process. Event mode requires a product encoder for the selected outcome. Deploy compatible readers before the first new job. Any eligible leader must maintain the reconciliation schedule while each process executes only its own queue. Check that the selected workers can read bindings and cannot replace or remove them. Provision actual provider permissions separately. Account verification alone cannot attest to the scope of a restricted key.

## Respond to interruption

Creation and confirmation use different stable identities. A lost creation reply allows the same unconfirmed creation only within its original deadline and deduplication window. After confirmation is authorized, recovery only reads the intent, even if the executor stopped before sending. A missing result or a request for customer action keeps the reservation under review.

The direct response, status inquiry and notice worker share one settlement decision. A conflicting charge before settlement holds the reservation. A conflict after settlement preserves the fact and its publication for investigation. Keep receipt, binding, job and decision history through the full replay and restoration horizon.

Use the same product settlement plan on every path that can record the first fact, including operator-assisted resolution. A duplicate observation of the same outcome leaves the committed local effect intact. An inconclusive inquiry can leave a payment under review. Investigate it against the original intent before requesting another inquiry.

For an [accepted notification](webhook-redrive.md), review its durable receipt with the authorized operator. For a [gap](webhook-gaps.md), verify continuity and the affected interval before requesting a targeted inquiry. On rollback suspend new work and preserve compatible readers. If histories differ, follow [independent restore](restore.md) before resuming execution or publication.

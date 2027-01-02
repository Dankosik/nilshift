# Run one payment against a Stripe test account

Use a fixed test card and automatic capture for one unique reservation. Supply authenticated owner, immutable price, currency and deadline. Define release and dispute authority. Partial capture, customer actions, refunds and live credentials require separate agreements and rules.

Use `tok_stripe_visa` as the payment token for the local Stripe command. Check [card amount limits](https://docs.stripe.com/currencies#minimum-and-maximum-charge-amounts) for the account and currency before accepting a reservation. The producer rejects amounts beyond the card ceiling. A provider refusal still consumes the original reservation payment.

## Assemble the roles

Isolate the `paystripe` database and credentials from ordinary payments. Fix account, history and settlement mode (local or events) at setup. Run the migrator separately, record approved account and verify grants before workers start.

| Process | Authority |
| --- | --- |
| API | Validate reservation and price. Accept and enqueue atomically on winning writes. No provider credentials in API or queue |
| Executor | Restricted test key (`rk_test_`) for account checks, creation, confirmation and inquiry. Persist binding before authorizing confirmation |
| Inquiry | Separate read-only test key (`rk_test_`) for overdue or targeted payments by original intent |
| Signed receiver | Signing secrets and webhook login. Prepare verifier before database access. Expose only the bounded signed HTTPS POST. Provide private health checks separately |
| Notice worker | Read-only test key (`rk_test_`). Verify identified intent's current status and local terms before settlement |
| Event relay | Broker access without Stripe credentials. Match stream, job and digest to fact before product contract verifies content |

Configure a [thin event destination](https://docs.stripe.com/webhooks/migrate-snapshot-to-thin-events) on the test account itself. Subscribe to `v1.payment_intent.processing` and `v1.payment_intent.succeeded` at `POST /webhooks/stripe`. Reject snapshots and connected-account contexts. The receiver selects the payments subscription. Accept both signing secrets until old deliveries drain.

## Separate public intake from payment commands

Install the signed receiver at the root before routing or path normalization. Reject query strings and escaped or noncanonical paths without redirects.

Check the receiver timeout before rollout. The default [signed intake](../building-a-service.md#receive-signed-notifications) reserves 550 ms for commit and 50 ms for the response. A timeout of 600 ms or less leaves no work time and fails startup. Leave enough additional time for verification and database work.

Provision application, worker and webhook logins per plan. The application creates payments without access to signed receipts. The webhook login reads the fixed account, records receipts and conflicts and accesses only webhook jobs.

For existing databases give `paystripe_webhook` application-equivalent connection, schema usage and search path without memberships or payment grants. Drain public intake before moving receipt rights and narrowing queue access. Preserve work. Verify signed delivery and duplicate under the dedicated intake login. Confirm workers finish the original job. Suspend on failure. Roll back only compatibly. Preserve grants and reconcile gaps before resuming.

Match settlement mode everywhere. Event mode needs an outcome encoder. Deploy readers first. Every leader maintains reconciliation but each process executes only its queue. Verify binding reads without replacement or deletion. Provision provider permissions separately. Account verification cannot prove key scope.

## Respond to interruption

Bind only the verified ID of a new, unconfirmed test intent with the requested terms. Treat incomplete evidence as uncertain and record contradictory evidence as a dispute.

Use distinct stable identities for creation and confirmation. Claim dispatch in the database before the original payment deadline. An authorized call may start or finish later. Retry a lost creation reply only for the same unconfirmed creation and bound the request by the remaining provider deduplication window. Once confirmation is authorized, only read intent even after pre-send crashes. Hold reservations for review on missing results or required customer action.

Stop repeating a creation request when Stripe rejects its parameters. Check the original terms and account permissions before recovery. A rejection cannot resolve an earlier lost reply or authorize release. Require matching intent identity and terms before recording a customer action. After worker shutdown, resume interrupted execution and targeted inquiries under their original limits. An interrupted automatic review still requires operator follow-up.

Expiry before the first creation attempt settles as a pre-send decline. Expiry with an existing intent or an uncertain earlier creation goes to review.

Share one settlement plan across direct replies, inquiries, notice workers and operator-assisted resolution. Conflicting charges hold reservations before settlement. After settlement preserve fact and publication for investigation. Duplicates leave committed effects intact. Retain receipt, binding, job and decision history through replay and restore. Investigate inconclusive inquiries under review against the original intent before requesting another.

For an [accepted notification](webhook-redrive.md), review its durable receipt with the authorized operator. For a [gap](webhook-gaps.md), verify continuity and the affected interval before requesting a targeted inquiry. On rollback suspend new work and preserve compatible readers. If histories differ, follow [independent restore](restore.md) before resuming execution or publication.

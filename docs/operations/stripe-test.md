# Run one payment against a Stripe test account

Use one isolated reservation, fixed test card and automatic capture. Supply authenticated owner, unique reservation, immutable price, currency and deadline. Define release and dispute authority. Partial capture, customer actions, refunds and live credentials need separate agreements and settlement rules.

## Assemble the roles

Choose local or event settlement at database setup. Fix migration history, account and mode. Use separate database and credentials from ordinary payments. Run the migrator separately, record the approved account and verify grants before starting workers.

| Process | Authority and responsibility |
| --- | --- |
| Product API | Validate reservation and price. Accept payment and enqueue initial work in the winning transaction. Exclude provider credentials from API and queue. |
| Executor | Use a restricted test key for account verification, intent creation, confirmation and inquiry. Persist binding before authorizing confirmation. |
| Inquiry worker | Reconcile overdue or selected payments against original intents with a separate read-only test key. |
| Signed endpoint | Give the dedicated receiver signing secrets and webhook login. Prepare verification before database access, bound requests and expose only signed HTTPS POST. Keep probes private. |
| Notice worker | Notifications identify intents. Verify current status with a read-only test key and match local terms before settlement. |
| Event relay | In event mode supply the Stripe relay with broker access and product publication contract. Check stream, original job and digest against payment fact before product content verification. Exclude Stripe credentials. |

Configure a [thin event destination](https://docs.stripe.com/webhooks/migrate-snapshot-to-thin-events) on the test account itself. Subscribe to `v1.payment_intent.processing` and `v1.payment_intent.succeeded` at `POST /webhooks/stripe`. Reject snapshots and connected-account contexts. The receiver selects the payments subscription. Accept both signing secrets until old deliveries drain.

## Separate public intake from payment commands

Provision new application, worker and webhook logins per migration plan. Isolate credentials per process. Webhook reads the fixed account, records receipts and conflicts and accesses only webhook jobs in the shared queue. Application creates payments without signed receipt access.

For existing test databases match `paystripe_webhook` connection, schema usage and search path to the application login without memberships or payment grants. Drain the old public endpoint before migrating receipt permissions and restricting queue access. Preserve accepted work. Start the receiver with its own login, verify signed delivery and duplicate, then confirm worker completion of the original job. Suspend on failure. Roll back only to a compatible receiver. Preserve grants and reconcile gaps before resuming.

Match settlement mode across processes. Event mode requires a product encoder for the selected outcome. Deploy compatible readers before new jobs. Every eligible leader maintains reconciliation. Each process runs only its own queue. Verify workers can read bindings but cannot replace or remove them. Provision provider permissions separately. Account verification cannot prove restricted key scope.

## Respond to interruption

Use distinct stable identities for creation and confirmation. Retry lost creation replies only for the same unconfirmed creation within original deadline and deduplication window. Once confirmation is authorized, only read intent even after pre-send crashes. Hold reservations for review on missing results or required customer action.

Share one settlement plan across direct replies, inquiries, notice workers and operator-assisted resolution. Conflicting charges hold reservations before settlement. After settlement preserve fact and publication for investigation. Duplicates leave committed effects intact. Retain receipt, binding, job and decision history through replay and restore. Investigate inconclusive inquiries under review against the original intent before requesting another.

For an [accepted notification](webhook-redrive.md), review its durable receipt with the authorized operator. For a [gap](webhook-gaps.md), verify continuity and the affected interval before requesting a targeted inquiry. On rollback suspend new work and preserve compatible readers. If histories differ, follow [independent restore](restore.md) before resuming execution or publication.

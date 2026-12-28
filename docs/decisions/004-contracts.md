# ADR 004 — Contract sources, identity boundaries, and evolution

## Decision

Keep wire contracts next to the service that owns them—**OpenAPI** specifications for external HTTP APIs and **Protobuf** schemas for unary gRPC and versioned events—and generate only derived wire bindings with standard tooling. Applications own handlers, business logic, configuration, assembly, and operation tests.

* **HTTP.** Share one OpenAPI source across frontend and Go bindings for operations, models, RFC 9457 problems, idempotency headers and security schemes. Mount profile-specific operations as separate extensions alongside common routes.
* **Response ownership.** Generate standard routing and parameter bindings. Typed JSON adapters enforce limits and dispatch to product success writers or error mapping. Direct handlers preserve authorization order and own checks and responses. Never rewrite a response. Final status, including implicit success on first body write, suppresses late Problem Details. Early hints still permit final errors.
* **Parameter failures:** Protected registration supplies the same safe binding error response to every generated operation. Public bindings use that response explicitly. For optional single-value queries, check the original query before using the bound values. A malformed continuation must never look like a request for the first page.
* **HTTP 404 and 405.** Replace router and application bodies with RFC 9457 `not_found` or `method_not_allowed` only for the exact pair `Content-Type: text/plain; charset=utf-8` and `X-Content-Type-Options: nosniff`. Preserve `Allow` on 405. Other bodies pass through. Use distinct media types for custom errors.
* **Strict client commands:** Reject unknown keys, duplicate keys, malformed UTF-8, trailing documents, and ambiguous absence versus zero. Emit uniform RFC 9457 problem responses including on parameter-binding failures, keeping internal causes and addresses private.
* **Signed notifications.** Assign an exact operation per subscription. Authenticate bounded original bytes and delivery time against configured source before interpreting fields. Allow only meaning-preserving additions. Reject ambiguous envelopes and withhold acknowledgement for unsafe projections of supported types. Never interchange client and notification credentials.
* **Contract discipline:** Lint and check breaking schema changes against supported releases; reserve removed Protobuf tags and names; treat schema diffs as necessary but insufficient because they miss authorization, semantics, and latency rules.

## Identity, delegation, and replay

* **Strict identity separation:** Separate API Bearer access tokens, browser OIDC sessions, and workload-to-workload mTLS. Login/ID tokens grant no API access, and workload certificates grant no end-user permissions.
* **OIDC trust.** Discover keys from the configured HTTPS issuer with explicit system or private roots. Require a secure URL for each endpoint in use. Portals require a token endpoint. Browser login needs authorization and token endpoints. Validate optional end-session endpoints and supplied access token hashes. Pin one asymmetric algorithm by default. With several, require algorithm metadata per accepted key. Require unambiguous key, single audience, expected client and bounded skew.
* **Rotation.** Share discovery and initial fetch. Rate-limit on-demand refresh. Once due, wait for refresh before admission so replacement keys apply immediately. Outages permit known keys only within maximum trust age. Unconfirmed misses mean dependency failure. Confirmed misses after refresh reject credentials.
* **Token times.** Require issuance and expiry as numeric seconds since the Unix epoch. Preserve fractional seconds on ordinary decimal timestamps. The supported range fits a signed nanosecond offset from the epoch. A missing not-before constraint is allowed, an explicit null is invalid.
* **Browser BFF.** Keep short-lived PKCE and logout return state in authenticated, encrypted host-only cookies. Unauthenticated flows never write to PostgreSQL. Store only opaque session handles and subject/session bindings there. Never store OAuth access or refresh tokens in PostgreSQL. Sessions survive provider outages while Back-Channel Logout immediately revokes matches. Protect unsafe requests with Fetch Metadata and Origin validation. Reject when both are absent.
* **Delegation.** For downstream RPC on a user's behalf exchange tokens at the discovered HTTPS endpoint for a fixed audience (RFC 8693). The issuer enforces scope reduction. Bind each mTLS peer to its authorized client identity. Never blindly forward `Authorization`, browser cookies or caller idempotency keys. Workers remain independent of sessions.
* **Bearer APIs.** Managed registration takes methods and paths from OpenAPI. Require unique operation IDs across documents and exact policy coverage per document. Independent service declarations catch accidental permission changes. Fail startup on missing requirements, empty scopes or disagreement. Enforce all scopes before custom policy, parameter binding or body reads. Challenge missing credentials. Return standard invalid-token errors without reasons for failed verification. Owners check current access before reads, writes, replay or mismatch disclosure.
* **API subsets.** A portal publishes only the operations it serves. Generate bindings for that subset and match its policy exactly. Check that an owner-only route stays unreachable even to an authorized portal caller.
* **Write uncertainty.** Distinguish a local failure before dispatch from a failure after dispatch. Only a documented rejection from the authenticated owner can establish that a dispatched command had no effect. A broken connection, malformed reply or unrecognized status leaves the outcome unknown.

### Browser sessions and delegation failures

Require session IDs in ID tokens, fresh IDs after logout and explicitly typed session-specific Back-Channel Logout tokens. Subject alone cannot identify one device. Check required API scopes at login and current local access on each protected request. Running replicas retain sessions during provider outages. New replicas need discovery and signing keys.

Serialize creation and logout per issuer, client and provider session. Logout atomically removes matching sessions and records revocation even during first login. Delayed callbacks must clear revocation and attempt deadline checks before replacement. Already authorized requests continue.

Synchronize clocks. Retain revocations on all replicas for the longest outstanding attempt plus inter-replica skew. Drain attempts before shortening retention. Migrate additively, drain old writers that ignore revocations, then switch login and logout together. On rollback retain expanded schema and suspend both flows until every writer enforces revocation.

Each browser replica needs one active key to issue login and logout cookies. During rotation, make the new key readable on every replica before switching issuance. Keep the old key for reading until the last attempt issued with it has expired. Established sessions survive key retirement because they use separate database handles.

An invalid subject token at exchange requires fresh authentication (401). A policy denial returns 403. Keycloak can report a revoked subject token as an invalid request after logout. Recognize that specific response without treating every invalid request as an authentication failure. Verify this distinction when changing providers.

## Client recovery

For a command without a replay key, stop after a lost response or an unknown outcome. Reconcile with the owner before deciding whether to submit a new command. Two intentional submissions with identical content can be distinct operations.

Assign each protected operation a stable ID and one explicit OAuth or OpenID Connect requirement with access-token scopes. Specify request, response headers, success body and machine-readable failures. Generate bindings, register matching policy and test mounted access and denial. Verify contract responses and regenerate to detect drift.

Publish guaranteed replay windows before automation. Before first write save key, account, tenant, parameters, preconditions and deadline based on first send. Recheck that deadline before every automatic replay. Persist stop decisions across restarts and sign-ins. Read verified resource links directly even after expiry.

Use HTTP status and problem code together. Titles are display text. A 5xx alone never authorizes a retry.

| Observation | Client action |
| --- | --- |
| Lost response or `outcome_unknown` | Check the original resource if known. Within the guaranteed window, replay only the same authorized request with the original key. |
| `idempotency_in_progress` | Wait before checking the same operation. Bound the total wait. |
| `idempotency_payload_mismatch` | Stop and identify which intent owns the key. |
| `version_conflict` on a conditional write | Read the current resource and resolve the edit before making a new decision. Never advance the precondition silently. |
| `forbidden` | Stop. Revoked access may hide a successful earlier write. |
| `internal`, an unfamiliar outcome or an uncertain replay window | Keep the request for reconciliation. Do not start a replacement operation automatically. |

## Asynchronous results

Acceptance promises durable responsibility for request and work. For observable completion link a stable authorized resource recording one request's outcome. Reuse an existing resource if suitable, otherwise create one per run. Preserve it across retries and cleanup. Admission pauses must preserve authorized replay, reads and completion.

Recheck permissions on replay, read and download. Expiry preserves export success. Show authorized readers availability and expiry. Link only available, permitted downloads. Losing source access hides metadata too. Replay never regenerates files.

Replaying a payment restores acceptance even after settlement. The local Payments demo shares a configured identity. Products must authenticate each caller, authorize the order and obtain the amount from a trusted source.

Read the linked payment and respect polling delays within the wait budget. Stop on budget expiry or review and retain the link for reconciliation. Settlement remains possible. Payment confirmation cannot establish inventory or shipment. Keep provider evidence and raw reasons private.

## Event evolution

The provider controls the format of an incoming notification. Retain the verified source, external identity and minimal versioned evidence needed to process and compare it. Check an existing identity even if the new type falls outside the subscription. A changed signature alone leaves the identity intact. Acknowledgement covers durable acceptance, a matching replay, a recorded dispute or a deliberately ignored unrelated type. It gives no assurance that a purchase succeeded or a recipient read a message.

Products control the events they publish to other services.

* **Immutable occurrences.** A versioned subject selects one Protobuf payload contract. A shared Protobuf envelope carries that subject, occurrence and entity identities, a timestamp, optional revision and causation, and the encoded payload. Consumers compare the delivered subject with the envelope and validate the domain fields. Replay preserves the complete original bytes.
* **Reader-first evolution:** Deploy compatible decoders before enabling writers of new schemas, and keep older readers alive while retries, quarantines, or backup restores can still deliver older payloads. Introduce a new versioned subject for breaking semantic changes.

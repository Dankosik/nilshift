# ADR 004 — Contract sources, identity boundaries, and evolution

## Decision

Keep wire contracts next to the service that owns them—**OpenAPI** specifications for external HTTP APIs and **Protobuf** schemas for unary gRPC and versioned events—and generate only derived wire bindings with standard tooling. Applications own handlers, business logic, configuration, assembly, and operation tests.

* **OpenAPI-first HTTP:** Describe external HTTP operations, request/response models, RFC 9457 problem schemas, idempotency headers, and security schemes in OpenAPI so frontend clients and Go server bindings share one source of truth. Keep operations shared by all profiles in the common contract. A profile that adds an operation owns a separate extension and mounts it alongside the common routes.
* **One response owner:** Generate standard HTTP routing and parameter bindings. A typed JSON adapter can enforce input limits and dispatch to the product's success writer or error mapping. Direct handlers retain the same authorization order and own their input checks and response. Once either path writes a response, the caller must leave it intact. The server ignores late Problem Details once it has committed a final status, including an implicit success on the first body write. Early hints still permit a final error.
* **Parameter failures:** Protected registration supplies the same safe binding error response to every generated operation. Public bindings use that response explicitly. For optional single-value queries, check the original query before using the bound values. A malformed continuation must never look like a request for the first page.
* **HTTP 404 and 405:** The server recognizes the standard plain text error format by the exact pair `Content-Type: text/plain; charset=utf-8` and `X-Content-Type-Options: nosniff`. For both router and application responses with these headers, it replaces the body with RFC 9457 Problem Details (`not_found` or `method_not_allowed`) and preserves `Allow` on 405. Other representations keep their original bodies. Use a distinct media type for a custom error body.
* **Strict client commands:** Reject unknown keys, duplicate keys, malformed UTF-8, trailing documents, and ambiguous absence versus zero. Emit uniform RFC 9457 problem responses including on parameter-binding failures, keeping internal causes and addresses private.
* **Signed provider notifications:** Give each subscription its own exact HTTP operation. Authenticate the bounded, untransformed bytes and the delivery time under the configured source before interpreting fields. Allow additive provider fields only when they leave the supported meaning unchanged. Reject ambiguous envelopes. Withhold acknowledgement when a supported type cannot be projected safely. Client credentials cannot authorize a notification or vice versa.
* **Contract discipline:** Lint and check breaking schema changes against supported releases; reserve removed Protobuf tags and names; treat schema diffs as necessary but insufficient because they miss authorization, semantics, and latency rules.

## Identity, delegation, and replay

* **Strict identity separation:** Separate API Bearer access tokens, browser OIDC sessions, and workload-to-workload mTLS. Login/ID tokens grant no API access, and workload certificates grant no end-user permissions.
* **Provider-neutral OIDC trust.** Discover signing keys from the configured HTTPS issuer using explicit system or private trust roots. Only consumers of an endpoint require its URL to be present and secure. Portals require a token endpoint. Browser login requires authorization and token endpoints, validates the optional end-session endpoint and checks the access token hash when provided. Pin one asymmetric signing algorithm by default. When several are enabled, each accepted key must identify its algorithm. Require an unambiguous signing key, one audience, the expected client and bounded clock skew.
* **Key rotation and outages.** Share discovery and the initial key fetch across callers. Refresh signing keys on demand at a bounded rate. Once a refresh is due, verifiers wait for its result so a successful replacement takes effect before the next admission. During an outage, known keys remain usable only within the maximum trust age. An unconfirmed key miss is a dependency failure. A miss in a successfully refreshed set rejects the credential.
* **Token times.** Require issuance and expiry as numeric seconds since the Unix epoch. Preserve fractional seconds on ordinary decimal timestamps. The supported range fits a signed nanosecond offset from the epoch. A missing not-before constraint is allowed, an explicit null is invalid.
* **Lean in-process browser BFF:** Carry short-lived PKCE and logout return state in authenticated, encrypted host-only cookies so unauthenticated flows never write to PostgreSQL. Store only opaque server-side session handles and subject/session bindings in PostgreSQL—never OAuth access or refresh tokens—so active browser sessions stay available during identity-provider outages while Back-Channel Logout revokes matching sessions immediately. Enforce cross-origin protection on unsafe browser requests using Fetch Metadata and Origin validation, failing closed when both headers are absent.
* **Explicit user delegation:** When a service invokes a downstream owner RPC on behalf of an end user, exchange the token at the discovered HTTPS token endpoint for a fixed audience (RFC 8693). Enforce scope reduction at the issuer. Use mTLS on the RPC connection and bind each allowed peer to its authorized client identity. Never forward raw user `Authorization` headers, browser cookies, or caller idempotency keys blindly. Background workers remain independent of user sessions.
* **Bearer-protected APIs** take each method and path from OpenAPI. The managed process owns registration. Each document must match its policies exactly, and operation identifiers must be unique across the mounted documents. Startup fails on missing requirements, empty scopes or a disagreement between contract and policy. Keeping an independent declaration in the service catches accidental changes to published permissions. The process checks every required scope before invoking even a custom product policy, binding parameters or reading the body. Missing credentials receive a Bearer challenge. Failed token verification adds the standard invalid-token error without disclosing the reason. The data owner verifies current resource permissions before reading, writing, or disclosing saved idempotent outcomes or payload-mismatch conflicts.
* **API subsets.** A portal publishes only the operations it serves. Generate bindings for that subset and match its policy exactly. Check that an owner-only route stays unreachable even to an authorized portal caller.
* **Write uncertainty.** Distinguish a local failure before dispatch from a failure after dispatch. Only a documented rejection from the authenticated owner can establish that a dispatched command had no effect. A broken connection, malformed reply or unrecognized status leaves the outcome unknown.

### Browser sessions and delegation failures

Browser sign-in requires a provider that issues a session identifier in ID tokens and assigns a fresh identifier after logout. Register session-specific Back-Channel Logout with explicitly typed logout tokens. A subject alone cannot select a single device. Applications that require an API scope check it at sign-in and enforce current account access locally on every protected request. Established sessions survive a provider outage on running replicas. Starting a new replica still requires discovery and signing keys.

Session creation and logout serialize per issuer, client and provider session. Logout atomically removes matching sessions and records the revocation even when the first login is still in flight. A delayed callback must pass both the revocation check and the original attempt deadline before it can replace a session. This does not cancel requests that already passed authorization.

Keep clocks synchronized. All replicas must cover the longest outstanding login attempt plus the clock skew between replicas when retaining revocations. Drain outstanding attempts before shortening that window. Apply the additive database migration first and switch login and logout traffic together after draining old writers. Older writers do not enforce recorded revocations. During a rollback, keep the expanded schema and suspend those flows until every writer can enforce revocation again.

Each browser replica needs one active key to issue login and logout cookies. During rotation, make the new key readable on every replica before switching issuance. Keep the old key for reading until the last attempt issued with it has expired. Established sessions survive key retirement because they use separate database handles.

An invalid subject token at exchange requires fresh authentication (401). A policy denial returns 403. Keycloak can report a revoked subject token as an invalid request after logout. Recognize that specific response without treating every invalid request as an authentication failure. Verify this distinction when changing providers.

## Client recovery

For a command without a replay key, stop after a lost response or an unknown outcome. Reconcile with the owner before deciding whether to submit a new command. Two intentional submissions with identical content can be distinct operations.

Give each protected operation a stable identifier and one explicit security requirement. Use OAuth or OpenID Connect to express required access-token scopes. Describe the request, response headers, success body and machine-readable failures in the service specification. Generate the bindings, register the handler with its matching policy, then exercise the mounted route with an authorized caller and a denied caller. Verify the response against the contract and regenerate again to catch drift.

Publish the guaranteed replay window before clients automate recovery. Before the first write, save the operation key, account, tenant, original parameters including preconditions, and the deadline derived from the first send. Recheck that original deadline before each automatic replay. Persist a decision to stop across restarts and sign-ins. Once a verified resource link is known, read it directly even after the replay window closes.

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

Acceptance alone promises durable responsibility for the request and its required work. If the caller needs to observe completion, return a stable resource link. Reuse an existing business resource when it identifies a single request, records its outcome and supports authorization. Otherwise the product owns a separate resource per run. Queue retries and cleanup must leave that record intact. Pausing new work must preserve authorized replay of earlier receipts, reads and completion of accepted work.

Check current permissions on replay, read and download. A successful export stays successful when its file expires. Show availability and expiry to authorized readers and include a download path only while the file is available and the caller can download it. Losing access to the source data also removes access to the metadata. Replaying acceptance never regenerates the file.

Replaying a payment restores acceptance even after settlement. The local Payments demo shares a configured identity. Products must authenticate each caller, authorize the order and obtain the amount from a trusted source.

Read the linked payment for the current result. Follow the polling delay only within the client's wait budget. If the budget expires or the payment enters review, stop polling and keep the link for reconciliation. The original payment may still settle. A confirmed payment alone says nothing about inventory or shipment. Keep provider evidence and raw reasons private.

## Event evolution

The provider controls the format of an incoming notification. Retain the verified source, external identity and minimal versioned evidence needed to process and compare it. Check an existing identity even if the new type falls outside the subscription. A changed signature alone leaves the identity intact. Acknowledgement covers durable acceptance, a matching replay, a recorded dispute or a deliberately ignored unrelated type. It gives no assurance that a purchase succeeded or a recipient read a message.

Products control the events they publish to other services.

* **Immutable occurrences.** A versioned subject selects one Protobuf payload contract. A shared Protobuf envelope carries that subject, occurrence and entity identities, a timestamp, optional revision and causation, and the encoded payload. Consumers compare the delivered subject with the envelope and validate the domain fields. Replay preserves the complete original bytes.
* **Reader-first evolution:** Deploy compatible decoders before enabling writers of new schemas, and keep older readers alive while retries, quarantines, or backup restores can still deliver older payloads. Introduce a new versioned subject for breaking semantic changes.

# ADR 004 — Contract sources, identity boundaries, and evolution

## Decision

Services own OpenAPI for external HTTP and Protobuf for unary gRPC and versioned events. Generate only bindings with standard tools. Keep handlers, logic, settings, assembly and operation tests in the application.

When a host supplies the transport, verify its mounted routes against the same published contract. Preserve the authenticated principal, tenant, operation identity and meaning of each key across equivalent entry points. Translate the confirmed outcome into the promised status, headers and body. Preserve any declared replay indication and recovery links. An ID alone cannot distinguish creation from replay.

* **HTTP.** Share operations, models, RFC 9457 problems, idempotency headers and security schemes across frontend and Go. Mount profile extensions separately alongside common routes.
* **Responses.** Generate routing and parameters. Typed JSON adapters enforce limits and dispatch success or errors. Direct handlers own checks and responses in the same authorization order. Classify command failures before cancellation. If a product error handler sends no final response, return a safe problem. Early hints permit final errors. Never overwrite or append to a response committed by final headers, a body write or a flush. Products own the status and body they send. On a plain multiplexer, invoke the error handler before writing any final response.
* **Input.** Reject unknown or duplicate keys, invalid UTF-8, trailing documents and ambiguity between missing fields and zero. Validate raw single-value queries before using bindings. Malformed continuations must never restart pagination. Return safe RFC 9457 problems even on binding failures. Protected registration installs this automatically. Public routes must install the same response explicitly. Hide causes and addresses.
* **404/405.** Translate router and application errors to `not_found` or `method_not_allowed` only with exactly `Content-Type: text/plain; charset=utf-8` and `X-Content-Type-Options: nosniff`. Preserve `Allow` on 405. Distinct media types preserve custom bodies.
* **Notifications.** Authenticate bounded original bytes and delivery time by configured source before interpretation. Require an exact operation per subscription and separate credentials. Accept only meaning-preserving additions. Reject ambiguity. Withhold acknowledgement when supported types cannot be projected safely.
* **Evolution.** Repository checks verify current bindings. Products lint contracts and compare against supported releases. Reserve removed Protobuf names and tags. Review authorization, semantics and latency separately.

## Identity, delegation, and replay

* **Separate identities.** API Bearer access, browser OIDC and workload mTLS confer distinct rights. Login tokens cannot authorize APIs. Certificates cannot grant user rights.
* **OIDC.** Discover keys via the configured HTTPS issuer with explicit system or private roots. Reject duplicate discovery fields and require the exact names for the issuer and key set URL before fetching keys. Require secure URLs where used. Portals need token endpoints. Browsers also need authorization endpoints. Validate optional end-session URLs and supplied access token hashes. Pin one asymmetric algorithm by default. When allowing several, require algorithm metadata per key. Require one unambiguous key, single audience, expected client and bounded skew.
* **Rotation.** Share discovery and initial fetch. Rate-limit refresh and wait when due before admitting callers. During outages use known keys only within trust age. Unconfirmed misses indicate dependency failure. Confirmed misses reject credentials.
* **Time.** Require numeric Unix seconds for issuance and expiry. Preserve decimal fractions within signed nanosecond range. Allow absent but never null not-before constraints.
* **Delegation.** For user RPCs use RFC 8693 at the discovered HTTPS endpoint for a fixed audience with issuer-enforced scope reduction. Bind mTLS peers to authorized clients. Never blindly forward `Authorization`, cookies or idempotency keys. Workers remain session-independent.
* **Bearer.** Register all protected documents together with globally unique operation IDs. Require independent matching policies per document to detect permission drift. Invalid or conflicting patterns, absent requirements, empty scopes or disagreements leave no usable multiplexer. Authenticate the entire protected surface, including redirects and routing failures. Check every scope before custom policy, binding or body reads. Challenge missing credentials and suppress reasons in standard invalid-token responses. Owners reauthorize reads, writes, results and conflicts.
* **Portals.** Publish, generate and authorize only served operations. Verify authorized portal users cannot reach owner-only routes.
* **Writes.** After dispatch only documented rejection by the authenticated owner proves no effect. Disconnects, malformed replies and unknown statuses leave outcomes uncertain.

### Browser sessions and delegation failures

* **Browser BFF.** Keep short-lived PKCE and logout return state in authenticated encrypted host-only cookies. Starting a fresh login requires no database write. Only a verified pending login cookie can cancel its own attempt across replicas. Store only opaque handle hashes, subject and session bindings, and expiring revocations in PostgreSQL. Exclude OAuth tokens. Protect unsafe requests with Fetch Metadata and Origin checks. Reject if both are missing.
* **Overlapping browser requests.** Reserve a fresh opaque handle inside each sealed login attempt. Completion or cancellation consumes the attempt once across replicas. A later sign-in or local sign-out carrying that attempt also removes a committed session whose cookie has yet to arrive. Retain the consumed handle hash through the original attempt window plus skew, separately from provider revocations. Check the deadline after replacement waits. Browsers apply cookies in response order, so overlapping navigations can still require a fresh sign-in.
* **Access.** Require session IDs in ID tokens and fresh IDs after logout. Check required scopes at login and local access per protected request. Existing replicas serve sessions during outages. New replicas need discovery and keys.
* **Logout.** Require explicitly typed session-specific Back-Channel Logout tokens. Subject alone cannot identify devices. Serialize creation and logout per issuer, client and provider session. Atomically revoke and remove matches even during first login. Recheck revocation and deadline before delayed callback replacement. Already authorized requests continue.
* **Rollout.** Synchronize clocks. Retain revocations everywhere for the longest outstanding attempt plus skew. Drain attempts before shortening their lifetime or changing the sealed login format. Expand schema, drain incompatible writers and switch both flows together. On rollback retain expansion and suspend both until all writers enforce revocation.
* **Cookie keys.** Issue login and logout cookies with one active key per replica. Enable reads everywhere before switching. Retain old keys through last attempt expiry. Existing sessions use independent database handles.
* **Exchange.** Invalid subject tokens require reauthentication (401), policy denials return 403. Recognize Keycloak's specific post-logout invalid-request response for revoked tokens. Avoid generalizing to all invalid requests. Recheck when switching providers.

## Client recovery

Specify stable operation ID, one explicit OAuth or OpenID Connect scope requirement, request, response headers, success body and machine-readable failures per protected operation. Generate, register matching policy, test allowed and denied responses against contract and regenerate for drift.

Publish replay windows before automation. Before dispatch save key, account, tenant, parameters, preconditions and the deadline derived from first send. Recheck expiry before each replay. Preserve stops across restarts and sign-ins. Without keys reconcile lost or uncertain replies before resubmitting. Identical content can represent distinct decisions.

Give each saved intent one writer at a time. If an interrupted writer may have lost a stop decision, reconcile before resuming. After verifying an acceptance link, a temporary read failure may pause polling. Resume with that link and keep creation closed.

Use status and problem code together. Titles are display-only. A 5xx alone never permits retry.

| Observation | Client action |
| --- | --- |
| Lost reply or `outcome_unknown` | Read verified resource links even after expiry. Replay only the original authorized request and key within guaranteed retention |
| 499 `request_canceled` | A child operation or the request was canceled. Reconcile pending writes before retrying. Cancellation alone proves neither rollback nor client disconnect |
| `idempotency_in_progress` | Recheck the same operation after a delay. Bound total wait across attempts |
| `idempotency_payload_mismatch` | Stop and identify the original intent |
| Conditional `version_conflict` | Reread and review before changing preconditions |
| `forbidden` | Stop. Revocation can hide success |
| `internal`, unknown result or uncertain window | Preserve for reconciliation. Never replace automatically |

## Asynchronous results

Acceptance commits responsibility for work. Link an authorized, stable outcome resource per observable request. Reuse business resources where suitable. Preserve status through retries and cleanup. Pausing admission must preserve authorized replay, reads and completion.

* **Exports.** Reauthorize replay, reads and downloads. Hide metadata after source revocation. Show availability and expiry. Link permitted, available files only. Expiry preserves success. Replay never regenerates files.
* **Payments.** The demo shares an identity. Products authenticate callers, authorize orders and obtain trusted amounts. Replay returns acceptance even after settlement. Poll the linked resource at prescribed intervals until review or budget expiry. Keep links for reconciliation because settlement remains possible. Payment proves neither inventory nor shipment. Hide provider evidence and raw reasons.

## Event evolution

Return HTTP 400 for malformed envelopes, including missing required timestamps. After signature and envelope verification, ignore events outside the subscription with HTTP 200 and no database lookup, even for known IDs. For subscribed events, return a retryable failure if projection or event time is unavailable after verification.

Retain the verified source, event ID and minimal versioned evidence for processing and comparison. A signature change alone leaves event identity intact. For supported events, shared intake returns 200 to acknowledge durable acceptance, a matching replay or a recorded conflict. It proves neither purchase success nor message readership.

For product-owned events, use one Protobuf payload contract per versioned subject. Include subject, occurrence and entity IDs, timestamp, optional revision and causation and encoded payload in the shared envelope. Match delivery subject and validate domain fields. Replay original bytes intact.

Test the committed decision in the product. Give the new reader retained events. In isolation, give both readers identical samples from the new writer with the feature off and on. Check the expected effect and broker acknowledgement. Redeliver the original bytes and require a second acknowledgement with one unchanged effect.

* **Keep the subject** when ignoring the addition preserves the decision.
* **Gate new values** when existing facts keep their meaning but older readers would decide incorrectly. Enable those values only if older readers cannot receive them, even after rollback. Disabling the feature leaves earlier obligations intact.
* **Version the subject** if existing facts change meaning or incompatible readers cannot be excluded. Route the new subject only to compatible readers.

Deploy compatible readers before writers. Retain them through retries, quarantine and restores.

For example, a 1,299-cent sale earns 12 points, or 24 for double points. An older reader can acknowledge both with 12. The inbox preserves that decision on replay. Match original publications to receipts by consumer, event ID and digest. Compare the award for that sale and member. Correct only confirmed differences with an idempotent adjustment. Hold missing or conflicting evidence for review.

When verifying a schema evolution in a product, test both old and new readers against retained publications and fresh samples, verify the durable effect and broker acknowledgement on redelivery, and require the full expected result for every pairing you intend to support.

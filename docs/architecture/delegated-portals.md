# Delegated HTTPS portals

Managed Bearer HTTPS portals expose HTTP without database credentials or brokers. Separate owners control records and commits. Direct HTTP follows identical business rules.

## Publish the intended surface

Share one OpenAPI document. Reference common schemas in an owner-only extension. Generate separately with the shared Bearer template. Portal clients get the common document, direct clients both. Preserve addresses, IDs and responses when splitting contracts.

Declare OpenID Connect, discovery URL and exact scopes per protected operation before publishing. Verify clients send access tokens. Cookies and ID tokens cannot authorize calls.

Register one matching policy per generated route. Verify coverage and scopes. Authenticate and apply policy before binding. Exchange only required scopes. Require one quoted nonzero command UUID and forward lowercase without quotes. Reject unexpected queries including bare question marks before body reads. Separate upload admission for pre-decode access checks. Lists retain query binding.

## Configure the ownership boundary

* Start the owner first. Grant portal workload health access and require delegated users for business methods. The managed owner checks every grant against registered unary methods before listening.
* Supply listener, TLS certificate and key, trusted issuer and audience, exchange client and secret file. Discover a token endpoint before serving. Key discovery alone cannot enable exchange. Startup neither issues tokens nor proves user exchanges.
* Bind owner address, mTLS name, generated RPC client and approved audience at startup. Never accept caller-selected destinations. The portal owns trust and connections through shutdown and checks owner readiness before and during service.
* Share owner write budgets across entry points. Cover owner reserves in RPC and portal response in HTTP. Successful exchange may exhaust the shared dispatch deadline.

## Limit the exchange at the issuer

Restrict confidential clients to intended audiences and forbid scope expansion even on direct requests. Verify single audience, portal client identity, unchanged subject and session, exact permissions and expiry no later than original. Match signed tokens to workloads and enforce current access at the owner.

Declare only delegable permissions on portal routes. Registration rejects OpenID login and offline access scopes. Each request receives its own scope list. A damaged exchange reply cannot establish a denial. Unsupported exchange and expiry of the owner credential alone indicate a dependency problem. Challenge the HTTP caller only when the user credential is invalid or expired.

For Keycloak enable [standard token exchange](https://www.keycloak.org/securing-apps/token-exchange). Put audience and client mappers in default scopes excluded from scope claims. Keep permissions optional. Request audience separately to avoid extra-scope rejection. Install mappers before portal rollout. Enable [downscoping client policy](https://www.keycloak.org/docs/latest/server_admin/index.html#downscoping) after every replica stops requesting technical scopes.

Test permitted reads and writes, direct read-to-write escalation attempts, returned permissions and wrong audience or peer rejection. Keep tokens short-lived. Logout can prevent exchange while issued tokens survive until expiry plus skew. Immediate revocation requires online authorization.

## Preserve recovery evidence

Owners check current access before returning stored results or payload conflicts. Supply success criteria with typed calls. Interpret existing resources and failed preconditions only for operations promising those rejections. Reservations may distinguish room conflicts from key reuse. Unspecified preconditions and missing or unusable write confirmations leave outcomes unknown through HTTP. Invalid read replies fail separately.

Budget for the complete Protobuf command, including the normalized operation key. Oversized commands fail locally with HTTP 413 even when the JSON body fits. A completed valid reply survives a later cancellation. A transport status alone cannot prove that a write never reached the owner.

Before sending persist original owner, caller, tenant, request version, parameters, key and recovery deadline. Separate credentials. After lost replies the same authorized caller can switch portals or use direct routes only while guarantees hold. Stop automatic retries across restarts on unknown version, uncertain history, revocation or inconsistent reply. Verified resource links remain useful after expiry.

See [Contract sources and evolution](../decisions/004-contracts.md) for client recovery and identity boundaries.

# Delegated HTTPS portals

A portal presents an external HTTP contract while a separate service owns the records and the decision to commit. Run the portal with the managed Bearer HTTPS profile. It needs no database credentials or broker. The owner can also accept direct HTTP requests under the same business rules.

## Publish the intended surface

Put operations shared by both entry points in one OpenAPI document. Give the owner a separate extension for its private operations and reference the shared schemas. Generate each set of bindings from its document. Bring the common Bearer template along when copying generation inputs. Give portal clients only the shared document. Direct clients need both.

Use an explicit OpenID Connect security requirement for each protected operation and publish the exact access-token scopes. Set the discovery URL to the product issuer before distribution. Verify that existing clients still send access tokens. An ID token or browser cookie cannot authorize the call. A product migrating from a single document should retain the original wire addresses, identifiers and response shapes while clients switch generation inputs.

Give the portal the generated routes and one policy per operation. The portal checks coverage and scope agreement when registering the routes. Each operation determines its own required scopes and requests exactly those scopes at exchange. Authentication and the operation policy precede parameter binding. A command requires one quoted, nonzero UUID. Pass its normalized lowercase value to the owner without quotes. Reject an unexpected query, including a bare question mark, before consuming the body. An upload that requires object access before decoding should use the command admission step separately. A list with query parameters retains its own binding.

## Configure the ownership boundary

Supply the portal listener, TLS certificate and key, trusted issuer and audience, token exchange client and secret file, approved target audience, and the owner's mTLS identity and address. The owner grants the portal workload access to the health check and requires a delegated user on business methods. The portal verifies the owner's readiness on startup and during service. Bring the owner up first. The process owns the trust source and RPC connection through shutdown.

Bind the destination address, TLS name, RPC client and audience together at startup. The caller cannot select a destination through request data. The portal must discover a token endpoint before serving. A working key endpoint alone is insufficient for exchange. Startup does not issue a user token or prove that a particular exchange will succeed.

Choose the owner's write budget for both direct and delegated paths. Leave room in the RPC timeout for the owner's reserves and in the incoming HTTP timeout for the response. Exchange and dispatch share the request deadline. A successful exchange does not guarantee enough time remains for the command.

## Limit the exchange at the issuer

Restrict each confidential portal client to the intended audiences. Require the issuer to prevent scope expansion even when a client calls the token endpoint directly. The portal verifies that the exchanged access token has one intended audience, the portal client identity, the same subject and session, exactly the requested permissions and an expiry no later than the original. The owner checks the signed token against the authenticated workload and enforces current resource permissions.

For Keycloak, enable [standard token exchange](https://www.keycloak.org/securing-apps/token-exchange) and the [downscoping client policy](https://www.keycloak.org/docs/latest/server_admin/index.html#downscoping). Place the audience and portal client identity mappers in default client scopes excluded from the token's scope claim. Keep business permissions optional. Request the audience separately from the permissions. An extra scope for audience selection can cause the issuer to reject an otherwise valid exchange.

Verify a permitted read, a permitted write and a direct attempt to obtain write access from a read-only token. Check both the returned permissions and the resource server's rejection of the wrong audience or peer. When migrating, provision the default mappers before switching the portal. Enable downscoping once every portal replica has stopped requesting technical scopes.

Use short-lived access tokens. A new exchange can fail after logout while an already issued token remains usable until expiry plus clock tolerance. Local verification cannot promise immediate revocation. Products requiring that guarantee need an online authorization decision.

## Preserve recovery evidence

The owner checks current access before returning a stored result or a payload conflict. Supply the portal's success criteria with the typed call. Declare the meaning of an already-existing resource or a failed precondition only on operations that promise that rejection. For example, a reservation can reject a room conflict separately from a key bound to a different request. An unspecified precondition failure leaves a write uncertain. The standard command policy preserves that uncertainty through the HTTP response. A missing or unusable write confirmation also leaves the outcome unknown. An invalid read reply is a separate failure.

Persist the original owner, caller, tenant, request version, parameters, key and recovery deadline before sending. Keep credentials separate. After a lost response, the same authorized caller may recover through another portal or a direct route only while the original guarantees hold. Stop automatic retries on an unknown version, uncertain receipt history, revoked access, or inconsistent response. Retain the stop decision across restarts. A previously verified resource link remains useful after the command replay window closes.

See [Contract sources and evolution](../decisions/004-contracts.md) for client recovery and identity boundaries.

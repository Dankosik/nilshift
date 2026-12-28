# Delegated HTTPS portals

A portal presents an external HTTP contract while a separate service owns the records and the decision to commit. Run the portal with the managed Bearer HTTPS profile. It needs no database credentials or broker. The owner can also accept direct HTTP requests under the same business rules.

## Publish the intended surface

Put operations shared by both entry points in one OpenAPI document. Give the owner a separate extension for its private operations and reference the shared schemas. Generate each set of bindings from its document. Bring the common Bearer template along when copying generation inputs. Give portal clients only the shared document. Direct clients need both.

Publish explicit OpenID Connect requirements and exact access-token scopes per protected operation. Set issuer discovery URL before distribution. Verify existing clients send access tokens. ID tokens and browser cookies cannot authorize calls. Preserve wire addresses, identifiers and response shapes while clients switch generation inputs from a single document.

Supply generated routes and one policy per operation. Registration checks coverage and scope agreement. Exchange exactly the operation's scopes. Authenticate and enforce policy before binding. Require one quoted nonzero command UUID. Send lowercase and unquoted to the owner. Reject unexpected queries, even a bare question mark, before reading bodies. Separate command admission for uploads requiring object access before decoding. Lists retain query binding.

## Configure the ownership boundary

Supply listener, TLS certificate and key, trusted issuer and audience, exchange client and secret file, approved target audience and owner mTLS identity and address. Start the owner first. Grant portal workload health access and require delegated users for business methods. The portal checks owner readiness at startup and during service and owns trust and RPC connection through shutdown.

Bind the destination address, TLS name, RPC client and audience together at startup. The caller cannot select a destination through request data. The portal must discover a token endpoint before serving. A working key endpoint alone is insufficient for exchange. Startup does not issue a user token or prove that a particular exchange will succeed.

Choose the owner's write budget for both direct and delegated paths. Leave room in the RPC timeout for the owner's reserves and in the incoming HTTP timeout for the response. Exchange and dispatch share the request deadline. A successful exchange does not guarantee enough time remains for the command.

## Limit the exchange at the issuer

Restrict confidential clients to intended audiences. Issuers must prevent scope expansion even on direct token requests. Portals verify a single intended audience, portal client identity, unchanged subject and session, exact requested permissions and expiry no later than original. Owners match signed tokens to authenticated workloads and enforce current access.

For Keycloak, enable [standard token exchange](https://www.keycloak.org/securing-apps/token-exchange) and the [downscoping client policy](https://www.keycloak.org/docs/latest/server_admin/index.html#downscoping). Place the audience and portal client identity mappers in default client scopes excluded from the token's scope claim. Keep business permissions optional. Request the audience separately from the permissions. An extra scope for audience selection can cause the issuer to reject an otherwise valid exchange.

Verify a permitted read, a permitted write and a direct attempt to obtain write access from a read-only token. Check both the returned permissions and the resource server's rejection of the wrong audience or peer. When migrating, provision the default mappers before switching the portal. Enable downscoping once every portal replica has stopped requesting technical scopes.

Use short-lived access tokens. A new exchange can fail after logout while an already issued token remains usable until expiry plus clock tolerance. Local verification cannot promise immediate revocation. Products requiring that guarantee need an online authorization decision.

## Preserve recovery evidence

Owners check current access before returning stored results or payload conflicts. Supply success criteria with typed calls. Interpret existing resources and failed preconditions only for operations promising those rejections. Reservations may distinguish room conflicts from key reuse. Unspecified preconditions and missing or unusable write confirmations leave outcomes unknown through HTTP. Invalid read replies fail separately.

Before sending persist original owner, caller, tenant, request version, parameters, key and recovery deadline. Separate credentials. After lost replies the same authorized caller can switch portals or use direct routes only while guarantees hold. Stop automatic retries across restarts on unknown version, uncertain history, revocation or inconsistent reply. Verified resource links remain useful after expiry.

See [Contract sources and evolution](../decisions/004-contracts.md) for client recovery and identity boundaries.

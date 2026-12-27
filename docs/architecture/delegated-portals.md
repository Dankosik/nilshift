# Delegated HTTPS portals

A portal presents an external HTTP contract while a separate service owns the records and the decision to commit. Run the portal with the managed Bearer HTTPS profile. It needs no database credentials or broker. The owner can also accept direct HTTP requests under the same business rules.

## Publish the intended surface

Put operations shared by both entry points in one OpenAPI document. Give the owner a separate extension for its private operations and reference the shared schemas. Generate each set of bindings from its document. Bring the common Bearer template along when copying generation inputs. Give portal clients only the shared document. Direct clients need both.

Use an explicit OpenID Connect security requirement for each protected operation and publish the exact access-token scopes. Set the discovery URL to the product issuer before distribution. Verify that existing clients still send access tokens. An ID token or browser cookie cannot authorize the call. A product migrating from a single document should retain the original wire addresses, identifiers and response shapes while clients switch generation inputs.

Register each complete group on the standard HTTP multiplexer with a policy per operation. The portal uses the same scopes for authorization and exchange. Authentication and the operation policy precede parameter binding. A command requires one quoted, nonzero UUID. Pass its normalized lowercase value to the owner without quotes. Reject an unexpected query, including a bare question mark, before consuming the body. An upload that requires object access before decoding should use the command admission step separately. A list with query parameters retains its own binding.

## Configure the ownership boundary

Supply the portal listener, TLS certificate and key, trusted issuer and audience, token exchange client and secret file, approved target audience, and the owner's mTLS identity and address. The owner grants the portal workload access to the health check and requires a delegated user on business methods. The portal verifies the owner's readiness on startup and during service. Bring the owner up first. The process owns the trust source and RPC connection through shutdown.

Choose the owner's write budget for both direct and delegated paths. Leave room in the RPC timeout for the owner's reserves and in the incoming HTTP timeout for the response. Exchange and dispatch share the request deadline. A successful exchange does not guarantee enough time remains for the command.

## Preserve recovery evidence

The owner checks current access before returning a stored result or a payload conflict. The portal validates a successful reply and translates only those conflicts the method defines. Treat a missing or unusable write confirmation as an unknown outcome unless the owner supplies reliable evidence of refusal. An invalid read reply is a separate failure.

Persist the original owner, caller, tenant, request version, parameters, key and recovery deadline before sending. Keep credentials separate. After a lost response, the same authorized caller may recover through another portal or a direct route only while the original guarantees hold. Stop automatic retries on an unknown version, uncertain receipt history, revoked access, or inconsistent response. Retain the stop decision across restarts. A previously verified resource link remains useful after the command replay window closes.

See [Contract sources and evolution](../decisions/004-contracts.md) for client recovery and identity boundaries.

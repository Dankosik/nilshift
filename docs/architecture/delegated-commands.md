# Delegated commands and peer reads

[Building a service](../building-a-service.md) · [API contracts](../decisions/004-contracts.md) · [Runtime](../decisions/012-runtime.md)

## Who decides whether a command ran?

The portal authenticates the user, checks the operation's scopes and exchanges the token for the selected owner. Its public contract contains only the operations it serves. Give the portal no database login. For a write, leave enough of the inbound deadline for both the owner's commit and the portal's response. Exchange and dispatch share the time left.

Owners bind each client certificate identity to client ID, audience and explicit methods. Grant readiness to a service identity. At startup require nonempty delegable scopes per business method, identical across permitted workloads. Reject missing scopes before product code. Verify trust and actual database rights before traffic and on readiness. Separate export or delivery processes may need different rights.

Use the same command, principal, normalized key and receipt for direct and delegated calls. Check current access before disclosing a previous decision or a conflict. The product owns this authorization, the meaning of each conflict and the validation of a successful reply.

| What the portal observes | What it can tell the caller |
| --- | --- |
| Exchange failed or the call stopped locally before dispatch | This attempt never reached the owner. Distinguish an expired credential, denied access, unavailable dependency and exhausted deadline. |
| A trusted owner sends a single confirmation of refusal or rollback in the response trailers | This attempt did not commit. Report the corresponding technical failure. A previous attempt can still have committed. |
| A complete, valid result or a documented business rejection | Return that decision. Interpret a precondition failure as a key mismatch only where the method promises that meaning. |
| A lost acknowledgment, repeated or conflicting outcome trailers, unreadable receipt, invalid success reply or undocumented write failure without evidence | Keep the outcome unknown. Preserve the original key and intent. Reconcile with the same owner within the original recovery window. |

Translate technical errors at transaction boundaries. Classify rollback only when possible commits always return success or explicit uncertainty. Query failures say nothing about writes. Exclude reply construction after success. A failed confirmation lookup cannot prove rollback. Report uncertainty for unconfirmable commits. Transport strips private errors, so rely on this attempt's status and evidence. Stop responding after disconnect.

## When may a read be omitted?

Products choose optional data. Previews may mark optional values missing on timeout, unavailability or confirmed overload. Final prices require them. Surface message limits without admission evidence, invalid content, conflict and credential failure. Failed mandatory lookups cancel siblings. Omit optional peers from readiness while mandatory reads work.

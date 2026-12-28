# Delegated commands and peer reads

[Building a service](../building-a-service.md) · [API contracts](../decisions/004-contracts.md) · [Runtime](../decisions/012-runtime.md)

## Who decides whether a command ran?

The portal authenticates the user, checks the operation's scopes and exchanges the token for the selected owner. Its public contract contains only the operations it serves. Give the portal no database login. For a write, leave enough of the inbound deadline for both the owner's commit and the portal's response. Exchange and dispatch share the time left.

The owner binds each permitted client certificate identity to a client ID, an audience and explicit methods. Grant the readiness probe to a service identity. Every allowed business method requires a nonempty set of delegable user scopes at startup. The same requirements apply to every workload allowed to invoke that method. A verified token missing any required scope is refused before product code runs. Check trust and the actual database permissions for these calls before accepting traffic and on readiness. A separate export or delivery process can have different permissions.

Use the same command, principal, normalized key and receipt for direct and delegated calls. Check current access before disclosing a previous decision or a conflict. The product owns this authorization, the meaning of each conflict and the validation of a successful reply.

| What the portal observes | What it can tell the caller |
| --- | --- |
| Exchange failed or the call stopped locally before dispatch | This attempt never reached the owner. Distinguish an expired credential, denied access, unavailable dependency and exhausted deadline. |
| A trusted owner sends a single confirmation of refusal or rollback in the response trailers | This attempt did not commit. Report the corresponding technical failure. A previous attempt can still have committed. |
| A complete, valid result or a documented business rejection | Return that decision. Interpret a precondition failure as a key mismatch only where the method promises that meaning. |
| A lost acknowledgment, repeated or conflicting outcome trailers, unreadable receipt, invalid success reply or undocumented write failure without evidence | Keep the outcome unknown. Preserve the original key and intent. Reconcile with the same owner within the original recovery window. |

Translate technical errors immediately at the transaction boundary. Only use the rollback classifier for an operation that returns either success or explicit uncertainty whenever commit is possible. Translate query failures without asserting anything about a write. Once the command succeeds, keep reply construction outside that classification. For example, a failed lookup while assembling the confirmation cannot establish rollback. Report uncertainty if the committed result cannot be confirmed. The transport removes private error messages, so use the status and evidence for this attempt. If the caller has disconnected, stop writing the response.

## When may a read be omitted?

The product chooses which data is optional. A preview may explicitly mark an optional value missing on timeout, unavailability or confirmed admission overload. A final price requires that value. An exhausted message limit without admission evidence, invalid content, conflict or service credential failure must remain visible as an error. A failed mandatory lookup cancels its sibling. Keep optional peers out of process readiness while mandatory reads still work.

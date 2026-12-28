# Conditional editing and recovery

[Architecture](README.md) · [Client recovery](../decisions/004-contracts.md#client-recovery) · [PostgreSQL ownership](../decisions/011-postgres.md)

An editor who loses a save response needs to know whether that edit succeeded, even after a colleague saves a later change. The client carries two facts across attempts. The **reviewed revision** identifies the state the editor approved changing. The **operation key** identifies the decision the editor wants to recover.

## What the editor can rely on

Read the editable data and its revision together from the owner. Before sending, keep the account, workspace, target, original revision, intended change and key together. Give a new decision a fresh key. Preserve a newer local draft while recovering an earlier save.

The Notes contract assumes one stable workspace per authenticated identity. Bind the verified issuer and subject to one workspace and actor. Revocation changes permissions while preserving that binding. Never resolve a pending edit against whichever workspace happens to be active today. A product with workspace switching must bind the original workspace explicitly and authorize it on every attempt.

| What the owner establishes | What the client can do |
| --- | --- |
| An authorized matching operation already succeeded | Confirm only that edit. If the follow-up read fails, refresh the resource later without resubmitting the save. |
| The caller can access both targets and the key belongs to a different target, revision or change | Stop and identify which intent owns the key. |
| A new edit targets an accessible resource whose revision has changed | Keep the draft, read current state and resolve the conflict before submitting a new decision. Never advance the precondition silently. |
| The caller lost access or the resource disappeared | Stop recovery. An earlier save may still have succeeded. |
| The reply was lost or commit remains uncertain | Within the guaranteed recovery window and a bounded wait, retry only the original request under its original identity and key. Otherwise retain it for reconciliation. |

For example, two editors read revision 7. The first save commits revision 8 and its reply is lost. The second editor gets a conflict, reviews revision 8 and submits a new decision that commits revision 9. A matching retry by the first editor returns the receipt for 8. A fresh read returns 9. There are two saved edits. If access was revoked before the retry, the service withholds the receipt and any indication of an intent mismatch.

## Where a save becomes durable

The service scopes the key to workspace, principal and operation. It compares the target, original precondition and meaningful fields as intent. Changing any of them under a successful key must be detectable. Only a committed save binds a key. A rejected new edit reserves no key. A failed retry cannot erase an earlier decision.

1. Authenticate and admit the caller before parsing a protected request. Check current resource rights before returning a saved decision or disclosing a mismatch. When the targets differ, check both on a consistent view.
2. Resolve ownership of the key before rejecting a stale revision. A preliminary lookup can miss a concurrent commit. The losing transaction reads the committed winner in a subsequent statement and follows the same authorization and replay rules. An unresolved winner leaves the outcome uncertain.
3. Only the winning writer may apply a new edit. Serialize the permission decision with revocation through commit. If revocation wins, refuse the write. If the save holds the grant first, it may finish before revocation. Establish that the target remains accessible before interpreting a failed conditional update as a version conflict. A missing row alone cannot distinguish deletion, hidden data and a stale revision.
4. Commit the receipt, the conditional change and any required durable work together. Keep network delivery outside the transaction. A confirmed rollback discards the whole attempt. A timeout after commit was sent can hide success.

The receipt identifies the revision saved by that decision. Whether this attempt recovered it is response metadata. Check that the receipt belongs to the submitted target and agrees with the expected transition before marking the edit complete. A truncated or inconsistent success response cannot confirm it. Only an authoritative read establishes current state.

The protected Notes API reads from the owner and keeps private data out of the [public display cache](../decisions/008-cache.md). The local preview cannot reach protected storage. Neither a cache hit nor a matching title can settle an uncertain write.

## Ownership and limits

Start with the assembly chassis when the standard receipt fits the service identity and the result can be prepared before the mutation. Preparation may protect mutable permissions. **Put the revision decision in the winning write.** The product owns intent comparison, authorization, the conditional statement and the meaning of an accepted edit. Use the underlying transaction and receipt primitives directly when existing records, result generation or the order of locks require it. Keep one authoritative receipt per decision.

Use the same write budget at startup and when executing the edit. Leave time for the response and for commit before looking up an earlier decision or starting a new one. A portal also needs time for its own response. Token exchange and the call to the owner share the remaining deadline. A positive work window at startup can disappear during authentication, so check the remaining time before dispatch. Choose a stricter minimum when an upload or remote read must finish before the write.

The Notes design keeps its existing edit history. Each accepted save advances the revision once, even when the title is unchanged. This makes the saved revision recoverable from the original precondition. A product that accepts an unchanged value without advancing its revision must retain the actual outcome. Every writer that invalidates a reviewed state must advance its revision. Returning to an old value or recreating a resource must never make an earlier precondition valid again.

Use an explicit domain revision when different representations share the same edit decision. Choose a strong HTTP validator when clients need conditional operations on a particular representation and the owner can maintain that validator across every variant. Neither approach establishes which save succeeded after a lost reply.

Apply the condition at the boundary that owns the invariant. A revision on one reservation cannot prevent another reservation for the same room. Enforce exclusivity on the shared room or protect the full set of facts that determines admission. Services without conditional edits need no additional infrastructure or common version schema.

## Choosing a receipt and observing the decision

For a predictable response, define a stored intent containing only the terms that bind a retry. Choose equality explicitly. Value comparison fits a record of identifiers, strings and integers. If two representations can mean the same thing, the product supplies that comparison. Keep credentials, routing details and retry deadlines out of the stored intent.

For a predictable edit, supply the change identifier and next revision as a candidate. Only the winner applies the edit and queues required work. Both an early lookup and a lost insertion race use the same replay check on the connection already held. Verify current access and the link between the saved decision and its history before comparing terms. When access depends on an identifier in the response and must precede intent decoding, use the explicit receipt path to authorize the saved response first.

When a business row or history already records the decision, keep that single source and observe the enclosing command once. A helper participating in another transaction cannot report a committed result. A quota refusal, paused admission or revision conflict is a product decision. An unconfirmed commit leaves the decision unknown, even when the caller timed out. A correlation reference helps find related events and cannot establish whether a save committed.

## Retention and release

The Notes recovery window covers the lifetime of the note, subject to current access. Deleting a note ends disclosure. The example retains its edit record, including the original title, and the key stays bound. Products must decide when to erase sensitive history and how long they can guarantee recovery and key recognition. Publish those limits before enabling automatic retries.

Preserve the scope, interpretation and ownership of earlier receipts across releases. Never assign a shared demonstration identity's history to a real user without evidence of ownership. Before enabling protected writes, close any older path that bypasses current permissions and let its in-flight operations finish or abort. An isolated demonstration can exercise earlier data formats without access to protected data.

Version the comparison and response independently. Keep the saved decision separate from presentation fields that may change. The standard reader expects the declared versions and status. Before changing writers, exercise retained receipts with the new reader and deploy support for any earlier formats still in use. If the saved status, format, required fields or history cannot support recovery, stop with an unknown outcome and retain the original binding. Roll back a writer only while the older release can still read every decision already accepted.

Restore resources and receipts consistently. If a rollback would weaken access checks or lose the ability to interpret prior decisions, pause affected writes and repair forward. If a restore may have lost acknowledged decisions, reconcile the affected interval before resuming automatic retries.

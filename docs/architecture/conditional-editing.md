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

Two editors read revision 7. The first saves 8 but loses the reply. The second gets a conflict, reviews 8 and saves 9 with a new decision. The first editor's matching retry recovers receipt 8. A fresh read shows 9. Only two edits committed. Revocation before retry hides both receipt and intent mismatches.

## Where a save becomes durable

The service scopes the key to workspace, principal and operation. It compares the target, original precondition and meaningful fields as intent. Changing any of them under a successful key must be detectable. Only a committed save binds a key. A rejected new edit reserves no key. A failed retry cannot erase an earlier decision.

1. Authenticate and admit the caller before parsing a protected request. Check current resource rights before returning a saved decision or disclosing a mismatch. When the targets differ, check both on a consistent view.
2. Resolve ownership of the key before rejecting a stale revision. A preliminary lookup can miss a concurrent commit. The losing transaction reads the committed winner in a subsequent statement and follows the same authorization and replay rules. An unresolved winner leaves the outcome uncertain.
3. Only the winner edits. Serialize permission with revocation through commit. Refuse if revocation wins. A save holding the grant may finish first. Confirm access before calling a failed conditional update a version conflict. Missing rows can mean deletion, hidden data or stale revision.
4. Commit the receipt, the conditional change and any required durable work together. Keep network delivery outside the transaction. A confirmed rollback discards the whole attempt. A timeout after commit was sent can hide success.

The receipt identifies the revision saved by that decision. Whether this attempt recovered it is response metadata. Check that the receipt belongs to the submitted target and agrees with the expected transition before marking the edit complete. A truncated or inconsistent success response cannot confirm it. Only an authoritative read establishes current state.

The protected Notes API reads from the owner and keeps private data out of the [public display cache](../decisions/008-cache.md). The local preview cannot reach protected storage. Neither a cache hit nor a matching title can settle an uncertain write.

## Ownership and limits

Use standard assembly when receipts fit service identity and results can precede mutation. Preparation may protect mutable permissions. **Check revision in the winning write.** Products own intent comparison, authorization, conditional SQL and acceptance semantics. Use transaction and receipt primitives directly when existing records, result generation or lock order require them. Keep one authoritative receipt per decision.

Share startup and execution write budgets. Before lookup or new work reserve commit and response time, including the portal's response. Exchange and owner call share the remainder. Authentication can consume the whole work window, so recheck before dispatch. Raise the minimum for prerequisite uploads or remote reads.

Notes retains edit history and advances once per save even for unchanged titles, making saved revisions recoverable from preconditions. If unchanged saves preserve revision, retain actual outcomes. Every writer invalidating reviewed state must advance revision. Reverting values or recreating resources must never revive old preconditions.

Use an explicit domain revision when different representations share the same edit decision. Choose a strong HTTP validator when clients need conditional operations on a particular representation and the owner can maintain that validator across every variant. Neither approach establishes which save succeeded after a lost reply.

Apply the condition at the boundary that owns the invariant. A revision on one reservation cannot prevent another reservation for the same room. Enforce exclusivity on the shared room or protect the full set of facts that determines admission. Services without conditional edits need no additional infrastructure or common version schema.

## Choosing a receipt and observing the decision

For a predictable response, define a stored intent containing only the terms that bind a retry. Choose equality explicitly. Value comparison fits a record of identifiers, strings and integers. If two representations can mean the same thing, the product supplies that comparison. Keep credentials, routing details and retry deadlines out of the stored intent.

For predictable edits propose change ID and next revision. Only winners edit and enqueue. On lookup hits and lost insert races reuse the same replay check and held connection. Verify current access and decision-history binding before comparing terms. Use explicit receipts when authorization needs a response ID before intent decoding.

Where business rows or history prove decisions, keep that sole source and observe the enclosing command once. Transaction participants cannot claim commit. Quota refusals, pauses and revision conflicts are product decisions. Unconfirmed commits remain unknown even on timeout. Correlation references locate events but cannot prove saves.

## Retention and release

The Notes recovery window covers the lifetime of the note, subject to current access. Deleting a note ends disclosure. The example retains its edit record, including the original title, and the key stays bound. Products must decide when to erase sensitive history and how long they can guarantee recovery and key recognition. Publish those limits before enabling automatic retries.

Preserve the scope, interpretation and ownership of earlier receipts across releases. Never assign a shared demonstration identity's history to a real user without evidence of ownership. Before enabling protected writes, close any older path that bypasses current permissions and let its in-flight operations finish or abort. An isolated demonstration can exercise earlier data formats without access to protected data.

Version comparison and response separately. Separate saved decisions from mutable presentation. Standard readers expect declared versions and status. Test retained receipts and deploy support for all active formats before changing writers. If status, format, fields or history prevent recovery, report unknown outcome and retain original binding. Roll back only to readers supporting every accepted decision.

Restore resources and receipts consistently. If a rollback would weaken access checks or lose the ability to interpret prior decisions, pause affected writes and repair forward. If a restore may have lost acknowledged decisions, reconcile the affected interval before resuming automatic retries.

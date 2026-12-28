# Conditional editing and recovery

[Architecture](README.md) · [Client recovery](../decisions/004-contracts.md#client-recovery) · [PostgreSQL ownership](../decisions/011-postgres.md)

Recover a lost save even after later edits. The **reviewed revision** identifies the approved starting state. The **operation key** identifies the save.

## What the editor can rely on

Read editable data and revision together from the owner. Before sending, persist account, workspace, target, revision, change and key. Preserve newer drafts during recovery. Use fresh keys for new decisions.

Notes binds verified issuer and subject to one workspace and actor through revocation. Products supporting workspace switches must explicitly bind and reauthorize the original workspace on every attempt.

| Observation | Action |
| --- | --- |
| Authorized matching save | Confirm that edit only. Retry failed refreshes without resaving |
| Both targets accessible but key bound to different target, revision or change | Stop and identify original intent |
| New edit, accessible target, stale revision | Keep draft and review current data. Never silently advance the precondition |
| Access or target lost | Stop. Earlier success remains possible |
| Lost reply or uncertain commit | Bound waits. Retry identical request, identity and key only within guaranteed retention. Otherwise reconcile |

Two editors read 7. One saves 8 but loses the reply. The other reviews a conflict and saves 9. Replay returns 8, fresh reads 9. Revocation hides results and mismatches.

## Where a save becomes durable

Scope keys to workspace, principal and operation. Compare target, original precondition and meaningful fields. Only a committed save binds a key. Refusals neither reserve fresh keys nor erase decisions.

1. Authenticate and admit before parsing. Check current rights before disclosure, including both targets in one consistent view if different.
2. Resolve key ownership before rejecting stale revisions. Lookup may miss concurrent commits. Insert losers reread the committed winner in a subsequent statement and follow normal replay checks. Unresolved winners mean uncertainty.
3. Only winners edit. Hold permissions through commit. Prior revocation blocks writing. Confirm access before interpreting failed updates as conflicts. Rows can disappear through deletion or concealment.
4. Commit receipt, conditional change and required work together. Keep network delivery outside. Confirmed rollback discards all. Post-dispatch timeout can hide success.

Validate complete receipt, target and transition before confirming saved revision. Replay status is response metadata. Only authoritative reads establish current state. Notes isolates protected reads from the [public display cache](../decisions/008-cache.md) and local preview. Matching titles cannot prove saves.

## Ownership and limits

* Use the same write budget at startup and execution. Before lookup or mutation reserve commit and response time including portal response. Exchange and owner call share the remainder. Recheck after authentication before dispatch. Allow extra time for prerequisite uploads or remote reads.
* Notes advances one revision even on unchanged saves. That makes saved revisions predictable. Otherwise retain actual outcomes. Every invalidating writer must advance revision. Reversion and recreation must never revive preconditions.
* Share domain revisions across representations or use strong HTTP validators for individual representations when maintainable across variants. Neither proves which save succeeded.
* Protect the shared invariant. Reservation revisions cannot prevent double booking. Enforce room exclusivity or protect all admission facts. Unconditional services need no extra infrastructure or version schema.

## Choosing a receipt and observing the decision

Use standard receipts for compatible identities and predictable results. Propose change ID and next revision. Preparation may protect mutable permissions. Products own authorization, conditional SQL, acceptance and equality. Compare canonical IDs, strings and integers by value. Supply semantic comparison otherwise. Retain only binding terms, excluding credentials, routing and retry deadlines.

On hits and lost races use the held connection to verify access and history binding before comparing terms. Use direct transaction and receipt primitives for special lock order, generated results or response-ID authorization before intent decoding. Keep one authoritative record, reusing business rows or history.

Observe the enclosing command once. Participants cannot claim commit. Quota refusals, pauses and conflicts are product decisions. Timeouts and correlation references cannot confirm commits.

## Retention and release

Notes permits authorized recovery throughout note lifetime. Deletion ends disclosure but retains edit, original title and key binding. Publish erasure, recovery and key recognition limits before automating retries.

* Preserve receipt scope, meaning and ownership. Never transfer demo history without ownership evidence. Before protected writes close bypasses and drain or abort in-flight work. Test old formats in isolation from protected data.
* Version comparisons and responses separately. Keep mutable presentation out of stored decisions. Verify declared status, versions, fields and history. Test retained receipts and deploy compatible readers before writers. When recovery fails report uncertainty and preserve binding.
* Roll back only with equivalent access and support for every accepted decision. Otherwise pause writes and repair forward. Restore resources and receipts together. Reconcile possible losses before automatic retries.

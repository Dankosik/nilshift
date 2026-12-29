# Delegated commands and peer reads

[Building a service](../building-a-service.md) · [API contracts](../decisions/004-contracts.md) · [Runtime](../decisions/012-runtime.md)

## Who decides whether a command ran?

Publish only the operations the portal serves. Give it no database credentials. Authenticate users, check scopes and exchange tokens for the owner. Reserve owner commit and portal reply time before exchange and dispatch.

Owners bind certificate identities to client IDs, audiences and explicit methods. Grant readiness separately to a service identity. At startup require identical nonempty delegable scopes per method across workloads. Enforce all before product code. Verify trust and actual database rights before traffic and on readiness. Export and delivery rights may differ.

Share command, principal, normalized key and receipt across direct and delegated calls. Products reauthorize results and conflicts, define conflict semantics and validate successes.

| Evidence | Conclusion |
| --- | --- |
| Exchange failure or local pre-dispatch stop | Owner never reached. Distinguish expiry, denial, outage and deadline |
| One trusted refusal or rollback trailer | Report technical failure. Excludes commit only for this attempt |
| Valid complete result or documented rejection | Return decision. Interpret preconditions as key mismatch only where specified |
| Lost ACK, duplicate or conflicting trailers, unreadable receipt, invalid success or unexplained failure | Unknown. Reconcile original key and intent with the same owner within retention |

Classify errors at transaction boundaries. Infer rollback only where possible commits always report success or uncertainty. Let one layer report a known refusal or rollback exactly once, even when the owner's local deadline expires while the caller can still receive the result. Query and reply construction failures cannot prove rollback. Report unconfirmable commits as unknown. Preserve a completed decision if the caller's timer fires afterward. Stop responding on disconnect.

## When may a read be omitted?

Products choose optional data. Previews may mark optional values missing on timeout, unavailability or confirmed overload. Final prices require them. Surface message limits without admission evidence, invalid content, conflict and credential failure. Failed mandatory lookups cancel siblings. Omit optional peers from readiness while mandatory reads work.

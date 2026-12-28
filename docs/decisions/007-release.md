# ADR 007 — Backend handoff and product releases

## Decision

Backend ships runnable source, build artifacts, contracts, schemas and operating guidance. Separate infrastructure provisions, deploys and operates environments. Products own release safety, packaging, dependency and license inventories, provenance, scans and verification.

## Boundary of ownership

| Backend supplies | Infrastructure owner supplies |
| --- | --- |
| Build inputs, container runtime contract, listener/health semantics, shutdown behavior | Registry, network, ingress, rollout, scaling, process supervision |
| Configuration schemas, trust requirements, roles/grants, migrations, verification queries | Provisioned databases, identities, secrets, certificates, backups |
| Stream, consumer, and retention requirements for selected workloads | Broker operation, replication, capacity, storage policy |
| Signals, portable dashboards, alert rules, recovery procedures | Monitoring stack, routing, escalation, on-call response |

## Safe application evolution

1. Expand grants and deploy compatible readers, leaders and subscribers while old processes finish. Verify pending evidence before switching writers. Pause affected work on gaps.
2. Test coexistence. Retain handlers and decoders through retries, quarantine, rollback and restores.
3. Roll back only with support for every field, receipt and job. After incompatible writes pause and repair forward. Reconcile uncertain effects before repeating. Rollback cannot undo calls, publication or deletion.

[Release handoff](../operations/release.md) · [Independent restore](../operations/restore.md)

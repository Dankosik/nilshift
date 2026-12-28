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

Compatibility requires the correct business outcome even when both versions accept the same bytes. Products identify the first decision or external action each predecessor cannot safely honor and the evidence needed to find affected operations. Deployment owners exclude that predecessor before enabling the change.

Once that boundary may have been crossed, keep incompatible versions out through replay and recovery. Rollback cannot undo calls, publication or deletion.

[Rollout and rollback](../operations/release.md#rollout-rollback-and-forward-repair) · [Independent restore](../operations/restore.md)

# ADR 007 — Backend handoff and product releases

## Decision

Backend delivers runnable source, buildable artifacts, contracts, schemas and operating guidance. A separate infrastructure repository provisions, deploys and operates environments. Products own release safety, packaging, dependency and license inventories, provenance, vulnerability scans and artifact verification.

## Boundary of ownership

| Backend supplies | Infrastructure owner supplies |
| --- | --- |
| Build inputs, container runtime contract, listener/health semantics, shutdown behavior | Registry, network, ingress, rollout, scaling, process supervision |
| Configuration schemas, trust requirements, roles/grants, migrations, verification queries | Provisioned databases, identities, secrets, certificates, backups |
| Stream, consumer, and retention requirements for selected workloads | Broker operation, replication, capacity, storage policy |
| Signals, portable dashboards, alert rules, recovery procedures | Monitoring stack, routing, escalation, on-call response |

## Safe application evolution

* **Expand first.** Grant new roles and deploy compatible readers, including leaders and subscribers, while old processes finish. Before switching schema or payload writers verify pending obligations meet new evidence requirements. Pause affected effects on incomplete history.
* **Test coexistence.** Retain handlers and decoders while retries, quarantine, rollback or supported restores can reintroduce old data.
* **Rollback.** Require binaries that handle every written field, receipt and pending job. After incompatible writes pause affected paths and repair forward. Rollback cannot undo provider calls, publication or deletion. Reconcile uncertain effects before repeating.

[Release handoff](../operations/release.md) · [Independent restore](../operations/restore.md)

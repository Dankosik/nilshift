# Security and deployment boundaries for nilshift

[Operations](docs/operations/README.md) · [Backend handoff](docs/operations/release.md)

Examples use synthetic identities and data. Supply production identity providers, trust roots and credentials separately. Exclude fixtures, synthetic credentials and fault controls from production. Keep anonymous development on isolated loopback without proxy or network exposure.

## Before accepting real traffic

* Validate issuer, audience, token profile, expiry and key rotation. Verify service identity separately. Enforce route permissions before reading protected HTTP bodies. Recheck current access to the object on reads, writes and replay before disclosing results or conflicts.
* For [direct calls and embedded services](docs/building-a-service.md#define-the-operation-first), the trusted caller must verify identity and required scopes. Never derive authority from client-supplied account or tenant IDs alone.
* Require verified TLS and mTLS outside isolated loopback development. Pin private roots where appropriate. Separate provisioning, migration, serving, worker and operator privileges. Forbid cross-service table access.
* Supply secrets and certificates at deployment. Exclude secrets, credentials, access-bearing URLs and sensitive payloads from source, images, logs, traces, metrics, errors and CI artifacts.
* Bound bodies, deadlines, outbound targets, pools, concurrency, retries and queues. Review proxy trust, CORS and browser credentials for client origins.
* Run non-root, read-only containers with dropped capabilities and explicit resource limits. Audit dependencies, transitive licenses and images before redistribution. Separate release and PR permissions.
* Define backup, restore, retention and deletion policies for business state, events, jobs, logs and deduplication keys. Test replay after recovery before production.

Products and infrastructure owners manage domains, certificates, secrets, identity providers, access, network isolation, vulnerability triage, recovery objectives and incident response.

## Risk acceptance and incident response

Independently review workflows, build inputs, tool pins and scanner changes. Checks never authorize deployment. Record owner, mitigation and expiry for unresolved release risks.

Stop promotion on suspected compromise.

* **Leaks.** Notify owners privately. Revoke and rotate credentials. Audit logs, artifacts and git history, where deleted secrets remain. Never report raw values.
* **Artifact advisories.** Freeze promotion, identify deployed digests, notify owners privately, assess reachability and verify rollback or patched digest before shipping.
* **Tooling.** Isolate builders, rotate affected access and reverify on trusted clean runners before resuming.

## Reporting

Report privately via [GitHub Security Advisories](https://github.com/Dankosik/nilshift/security/advisories/new) with affected revision, impact and minimal synthetic reproduction. Never use public issues or pull requests. Exclude live credentials and customer data.

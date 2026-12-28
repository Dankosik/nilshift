# Security and deployment boundaries for nilshift

[Operations](docs/operations/README.md) · [Backend handoff](docs/operations/release.md)

Reference services use synthetic data and identities. No production identity provider, trust root or credential ships here. Exclude fixtures, synthetic credentials and fault controls from production builds. Restrict anonymous development to isolated loopback. Never expose it through proxies or network interfaces.

## Before accepting real traffic

* Validate issuer, audience, token profile, expiry and key rotation. Verify service identity separately. Authorize every action and replay against current policy before reading protected bodies.
* Require verified TLS and mTLS outside isolated loopback development. Pin private roots where appropriate. Separate provisioning, migration, serving, worker and operator privileges. Forbid cross-service table access.
* Supply secrets and certificates at deployment. Exclude secrets, credentials, access-bearing URLs and sensitive payloads from source, images, logs, traces, metrics, errors and CI artifacts.
* Bound bodies, deadlines, outbound targets, pools, concurrency, retries and queues. Review proxy trust, CORS and browser credentials for client origins.
* Run non-root, read-only containers with dropped capabilities and explicit resource limits. Audit dependencies, transitive licenses and images before redistribution. Separate release and PR permissions.
* Define backup, restore, retention and deletion policies for business state, events, jobs, logs and deduplication keys. Test replay after recovery before production.

Products and infrastructure owners manage domains, certificates, secrets, identity providers, access, network isolation, vulnerability triage, recovery objectives and incident response.

## Risk acceptance and incident response

Independently review workflow, build input, tool pin and scanner configuration changes. Passing checks never authorizes deployment. Record unresolved exposures with owner, mitigation and expiry in the product release decision.

* **Suspected leak.** Stop promotion, privately notify the owner, revoke and rotate credentials. Audit git history, logs and artifacts. File deletion leaves history exposed. Keep raw values out of tickets and reports.
* **Published artifact advisory.** Freeze promotion, identify affected deployed digests, privately notify owners, assess reachability and ship a verified rollback or patch digest.
* **Compromised tooling.** Isolate the builder, rotate affected access and verify again on a clean trusted runner before resuming releases.

## Reporting

Report privately via [GitHub Security Advisories](https://github.com/Dankosik/nilshift/security/advisories/new) with affected revision, impact and minimal synthetic reproduction. Never use public issues or pull requests. Exclude live credentials and customer data.

# The nilshift vision

[Roadmap](roadmap.md) · [Building a service](building-a-service.md) · [Source ownership](decisions/003-distribution.md) · [Backend handoff](decisions/007-release.md) · [Architecture](architecture/README.md)

**nilshift is a composable backend platform for Go. Bring your own framework or use the complete stack.**

Your first commit should be a feature. Our ambition is to give a coding agent a brief and a working foundation tonight and review a usable backend by morning. The product owns the source and domain model. The platform should leave the author free to decide how the product works, even when requests race, replies disappear or a worker restarts.

## Three ways to use one platform

| Starting point | What to reuse | What stays with the product |
| --- | --- | --- |
| An application already owns a transaction | A component that records a job or event in that transaction | Decide what must happen together and commit or roll back |
| A service needs a recoverable write | A workflow that coordinates the transaction and recovery by key | Define the change, intent, permissions and evidence for replay |
| A new API, worker or migrator | The same components and workflows with a runner | Supply contracts, rules, dependencies and operational policy |

Choose per operation and process. A service can use all three. The [invitation example](../examples/README.md#retry-an-invitation) shows how a direct Go caller and a managed HTTP service share the same operation.

## What we solve once

Two clients competing for the last room have different intentions. The product decides which reservation wins and enforces that rule in storage. A client repeating the winning request after losing its reply needs the original decision. The platform can coordinate [recovery by key](decisions/004-contracts.md#client-recovery), while the product checks whether the caller can still see that booking.

| Shared infrastructure | Product decisions |
| --- | --- |
| Hardened HTTP/gRPC, strict configuration, redacted logs and OTel | Endpoints, OpenAPI/Protobuf contracts and boundaries |
| Sign-in, fail-closed authentication and transport trust | Accounts, enrollment, organizations, roles and permissions |
| Pools, transactions, commit classification and receipt handling | Tables, queries, uniqueness, intent equality and access to saved results |
| Durable jobs, transactional outbox and inbox deduplication | Events and reactions |
| Mail API, mandatory-TLS SMTP and payment inquiries | Recipients, templates, billing, timing and cancellation |

## What framework independence means

The [product operation](architecture/README.md#shared-vocabulary) is an ordinary Go method. A developer can call it without starting a server. Changing the HTTP framework should leave its rules, transaction, permissions and recovery intact. The host still has to meet the transport and lifecycle contract.

Keep the [two-layer design](decisions/001-stdlib-foundation.md). Choose concrete infrastructure where it carries a guarantee. For example, committing work and its job together depends on sharing a native PostgreSQL transaction. Changing the database or queue requires fresh evidence for that guarantee.

## How backends are assembled

Copy once ([ADR 003](decisions/003-distribution.md)). Import per executable ([Building a service](building-a-service.md)). Unused components add no binary size. Stateless HTTP needs no database or broker credentials. Build from the guide and packages. Isolate minimal verification examples, synthetic identities and fault injection.

## Two topologies, equally first-class

Preserve business rules, durability and recovery in either topology.

* One service commits state and jobs together in PostgreSQL. Workers run after commit without a broker.
* Independent services use unary mTLS gRPC with explicit user delegation or transactional outbox → JetStream → deduplicating inbox.

Prefer self-hostable open source and open protocols. Isolate SaaS behind thin SDK or protocol adapters. Recheck retries and confirmation before switching providers.

## Where the backend ends

[ADR 007](decisions/007-release.md) assigns backend code, OpenAPI/Protobuf contracts, schemas, grants, broker profiles, build inputs, probes, dashboards, alerts and recovery guidance to backend teams. Frontends consume OpenAPI. Infrastructure owns hosting, secrets, certificates, rollout, monitoring and backups. Test production paths locally in isolation.

## How we judge progress

Can another author add the next operation without rediscovering how to handle authorization, competing writes or uncertain replies? Count the decisions and failure cases they still have to get right, including setup and recovery. A shorter handler helps only if the work gets simpler across the service.

Check the user journey separately. A driver who booked a slot must still be able to find the time and place after signing in again. A durable reservation alone cannot answer that question. The [roadmap](roadmap.md) separates demonstrated behavior from the next experiments.

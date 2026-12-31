# Architecture and ownership

[Building a service](../building-a-service.md) · [Product vision](../vision.md) · [Conditional editing](conditional-editing.md) · [Messaging](messaging.md) · [Technology stack](../technology.md) · [Decisions](../decisions/README.md)

Copy once ([ADR 003](../decisions/003-distribution.md)) and import per binary. Choose [how much to adopt](../vision.md#three-ways-to-use-one-platform) independently of how many services you run.

## Shared vocabulary

| Term | Meaning in nilshift |
| --- | --- |
| Host | The application that runs the code. It owns process configuration, resource lifetimes and shutdown, directly or through a runner |
| Transport | The HTTP or RPC boundary that verifies credentials, enforces admission, translates inputs and returns a protocol response |
| Product operation | A user or system action such as creating an invitation. The product defines the rules and who can perform or observe it |
| Component | An independently usable capability, such as a producer that records work in a supplied transaction |
| Workflow | A reusable sequence that enforces a guarantee, such as choosing one writer and recovering its decision on retry |
| History command | A write workflow for a product whose own records prove the original intent and result. The product checks access and selects the winning decision. The workflow manages the budget, lookup and transaction completion |
| Receipt command | A write workflow that records the decision separately when the product's current state cannot prove it. [Typed and explicit receipts](../building-a-service.md#use-a-standard-receipt) share election and transaction control |
| Runner | Assembly that manages startup, readiness, serving or processing, and shutdown for an executable |
| Intent | The meaningful input and preconditions the product compares to decide whether a request repeats the same decision |
| Replay | Recovering a decision under the original tenant, principal, operation and key after checking current access and matching intent. A deliberate resend is a new action |
| History read | Inspecting a saved decision without attempting the write. Permission can differ from both replay and reading the current resource |

## Two platform layers and their owners

| Owner | Owns | Delegates |
| --- | --- | --- |
| Product | Operations, schema, atomic changes, permissions, OpenAPI/Protobuf, freshness and event meaning | Transport handling, transaction control, scheduling and redaction where the selected components cover them |
| Layer 2 | Workflows for history, receipt election, deduplication, redrive and route guards. Runners for APIs, workers, relays, subscribers and migrations | Business policy, payloads, custom flows and repairs |
| Layer 1 | Independent fail-closed components for HTTP/gRPC, trust, configuration, telemetry, database access, transactional producers and external clients | Assembly, policy and credentials |
| Backend delivery | Generation, static and boundary checks, tests, build inputs and portable diagnostics | Provisioning, hosting, secrets, backups, rollout and paging |

Layer 2 imports Layer 1, never the reverse. A host may use a workflow without adopting the entire stack or use a component directly. Stateless HTTP starts without database, cache or broker credentials. Local jobs require no broker.

## One operation in different hosts

An invitation starts with a verified identity. The product resolves the member and decides who may invite and who may read the original invitation. A receipt command manages the transaction. The winning write records the invitation and any required mail job together. The worker handles delivery after commit.

An estimate approval already preserves the original review and amount. A [history command](../building-a-service.md#recover-a-write-by-key) recovers the approval number after a later revision. A separate read shows the current price. If the approval belongs to a [larger transaction](../building-a-service.md#choose-the-transaction-boundary), only its owner can confirm success.

| Entry point | What the caller supplies |
| --- | --- |
| Direct Go call | A trusted identity with the required permissions, local membership, a scoped key and typed input. The operation rechecks current rights |
| Route in an existing server | Host authentication, route policy and a single decoding and response path around the same method |
| Mounted HTTP branch | The host supplies trust and the protected route policies. The handler authenticates the entire branch. The host retains admission, readiness, deadlines, drain and release |
| Standard runner | The product supplies its routes, policy and storage checks. The runner manages the process and its dependencies |

Changing the transport must preserve the identity, key scope, meaning of the input and confirmed outcome. Check the [wire contract](../decisions/004-contracts.md) and [host responsibilities](../decisions/012-runtime.md#host-ownership) separately. A successful direct call cannot establish how the mounted service handles a malformed request or shuts down.

## Conceptual service layout

Separate generated bindings from handwritten code. Inject only required dependencies and keep clients at the edges of business logic.

| Concern | Responsibility |
| --- | --- |
| Entry point & configuration | Validate settings, initialize redacted logging and wire dependencies. Standard runners use strict exact-case YAML. Unwind partial startup and shut down cooperatively on signals in reverse order of acquisition. |
| Transport handlers & wire types | Authorize protected HTTP routes before binding parameters or parsing bodies. Bound and strictly decode payloads. Translate failures to RFC 9457 problems or RPC errors without leaking internals. |
| Use-case logic | Authorize actions and resources. Define transactions, failure policy and partial degradation. |
| Domain rules | Encapsulate independent or shared invariants. Keep simple single-path rules in use cases. |
| Storage & migrations | Own tables, constraints and least-privilege queries. Use one transaction handle for atomic writes. Reserve DDL for a separate migrator. |
| Outbound clients & consumers | Check presence, bounds and consistency before mapping RPC and SDK results to domain values. Decode events and apply rules through an inbox. |

## Synchronous boundaries and partial degradation

* Use OpenAPI REST externally and Protobuf unary mTLS gRPC between services. Separate workloads from users through explicit audience-scoped token exchange ([ADR 004](../decisions/004-contracts.md)).
* Authorize and check saved decisions before peer calls. Release locks and pool slots before network waits.
* Reserve persistence and reply time. Parallelize independent reads and cancel siblings on mandatory failure ([ADR 012](../decisions/012-runtime.md)).
* Only independent previews or displays may explicitly omit optional data. Surface required failures. Never substitute stale or zero prices, permissions or identities.
* Liveness bypasses admission and authentication. Readiness checks admission and required operations only. Exclude optional caches and collectors. Keep local replay outside route-wide breakers.

## Data and cache boundaries

* For [resource reads and cursor pagination](get-and-cursor-pagination.md), check visibility on each read and resume after the last visible row delivered. Exact exports need reproducible views.
* Each service owns its database and migrations. Never access peers' tables directly ([ADR 011](../decisions/011-postgres.md)). Use RPC or durable events ([Messaging](messaging.md)).
* Commit business changes, recovery evidence and required work atomically. [Recover a lost reply](../building-a-service.md#recover-a-lost-reply) against the authoritative store. A committed job establishes an obligation. Delivery requires separate evidence.
* Share small public projections only among equally entitled readers. Expiry starts at insertion. Late fills and shared snapshots may outlive commits. Confirm by fresh direct read ([ADR 008](../decisions/008-cache.md)).
* Limit display participants before cache access, including subscriptions surviving cancellation. Share a source concurrency limit across views on one pool. Release connection and capacity before filling. Both limits apply during outages and without caching.
* Withdraw readiness and drain HTTP first. Skip new optional writes on drain. Under one budget one owner waits for detached loads and fills, closes cache, flushes telemetry and closes PostgreSQL. If users exceed drain or cleanup budgets, fail with dependencies available until exit.

## Complete means usable

Ship bounded configuration, least privilege, redacted diagnostics, ordered shutdown and explicit recovery without requiring a specific cloud, Kubernetes distribution or mesh.

# RPC and User Delegation

[Building a service](../building-a-service.md) · [Quickstart](../quickstart.md) · [Delegated commands](../architecture/delegated-commands.md) · [Delegated portals](../architecture/delegated-portals.md) · [Runtime ADR](../decisions/012-runtime.md)

Use this guide to expose and call unary mTLS gRPC services between internal workloads, or to delegate end-user requests from an isolated HTTP portal to a data-owning RPC service using RFC 8693 token exchange.

## Workload-to-workload unary mTLS gRPC

Workload certificates identify a calling binary—they grant no end-user rights. The data owner still authorizes tenant, object, and action for every call (for example, storefront reads stock, checkout also reserves stock, and monitoring probes readiness only).

Define every RPC contract in Protobuf, keep `buf.gen.yaml` beside `api/`, generate bindings into `gen/` or `internal/gen/`, and check each contract explicitly in CI:

```sh
go run ./dev/generate generate proto inventory/api
go run ./dev/generate check proto inventory/api
```

Choose one access policy per unary gRPC method:

* **Workload calls** (`internal/platform/rpc/peer`, `peerapi`, `pgpeer`) reject user authorization metadata.
* **Delegated calls** (`internal/platform/rpc/delegation`, `delegatedrpc`) verify both the calling workload's mTLS identity and the user's exchanged token, audience, client, and scopes together.
* Note that [unary message decoding](../decisions/012-runtime.md#decision) can fail before method authorization runs.

### Server assembly (`peerapi` and `pgpeer`)

* **Per-peer method allowlists.** Register generated gRPC services and grant exact full method names per exact lowercase client DNS identity (`peer.ServiceAccess` or `peerapi.Methods`). Share a grant list only when two peers have identical rights. The workload profile allows every admitted peer to probe gRPC health/readiness; the delegated profile requires an explicit separate probe grant.
* **Managed startup checks.** Both `peerapi.Main` (stateless) and `pgpeer.Main` (PostgreSQL-backed) verify at startup that every granted method is registered and unary, and require an explicit policy for every configured peer.
* **Storage profiles.** Use `peerapi` for stateless RPCs. For PostgreSQL owners, use `pgpeer.Main` with either `pgpeer.Application(writes)` (enforcing write budgets) or `pgpeer.Reader(view)` for a [dedicated read-only projection](../operations/reader.md). Run schema checks once after opening the pool, attach any required River producers during `Mount`, verify product access and registered queue grants before serving, and repeat both on readiness. Verify in tests that revoking an enqueue grant blocks cold startup and flips a running server unready.
* **Error mapping (`internal/platform/rpc/pgrpc`).** Map PostgreSQL read and write errors with `pgrpc.Errors` so unknown commit outcomes are preserved and confirmed uncommitted failures set the `peer.MarkUncommitted(ctx)` trailer for caller-side timeout classification.
* **Existing gRPC hosts.** If you embed unary authorization into a host-owned `*grpc.Server`, the host owns verified mTLS, streaming policy (platform auth covers unary calls only), method registration verification, message size limits, deadlines, health registration, and graceful drain.

```go
func main() {
	opts := pgpeer.Options{
		Name:       "inventory",
		ConfigFile: "cmd/rpc/inventory.yaml",
		Database:   pgpeer.Application(postgres.DefaultWriteBudget()),
		Methods: func(peerDNS string) ([]string, bool) {
			switch peerDNS {
			case "checkout.internal":
				return []string{"/inventory.v1.StockService/Reserve"}, true
			case "storefront.internal":
				return []string{"/inventory.v1.StockService/GetStock"}, true
			default:
				return nil, false
			}
		},
		Preflight: inventory.CheckSchema,
	}
	pgpeer.Main(opts, inventory.CheckAccess, mountInventory)
}
```

### Calling a peer (`rpc/peerclient`)

Attach one process-owned `*grpc.ClientConn` per destination and trust profile on `*proc.Scope`, then wrap it with your generated Protobuf client:

* Use `peerclient.TLS` for request-serving callers, `peerclient.WorkerTLS` for background workers, and `peerclient.Local` for loopback-only services.
* Mark dependencies `peerclient.Required` when unavailability must fail readiness and protected startup (local gateways may still start). For optional peers, decide [when a read may be omitted](../architecture/delegated-commands.md#when-may-a-read-be-omitted) per operation.
* **Identity and certificates.** A caller such as `checkout.internal` may dial an address like `10.2.0.15:8443` while expecting server DNS identity `inventory.internal` and presenting client certificate `checkout.internal`. Telemetry service names grant nothing. Use explicit CA files and role-appropriate certificates matching one exact lowercase DNS SAN, roll processes after certificate replacement, and never treat TCP/TLS connectivity alone as proof of readiness.
* **Verification.** Use disposable test-server certificates (`internal/platform/rpc/peer/peertest`) to exercise allowed callers, denied callers, and readiness-only callers on the same method. Verify [evidence of refusal or uncertain commit](../architecture/delegated-commands.md#who-decides-whether-a-command-ran) across the transport and preserve idempotency keys through recovery.

## User-delegated unary RPC and HTTP portals

Serve HTTP directly from the data owner when one binary owns both the API contract and PostgreSQL. Introduce a [delegated HTTP portal](../architecture/delegated-portals.md) (`internal/platform/rpc/delegation/portal`) and delegated RPC owner (`internal/platform/rpc/delegatedrpc`) only when an edge service must publish a subset of operations without direct database access. Workload-only calls need no delegation.

```go
func main() {
	p := portal.Portal[reservationsv1.ReservationServiceClient]{
		ServiceName:    "reservations-portal",
		ConfigFile:     "cmd/portal/portal.yaml",
		StartupTimeout: 5 * time.Second,
		Writes:         budget.DefaultWrite(),
		NewClient:      reservationsv1.NewReservationServiceClient,
		Routes:         mountPortalRoutes,
	}
	p.Main()
}
```

Use `portal.Config` for strict YAML configuration loaded by `Portal.Main()`, or invoke `Portal.Run(ctx, bearerCfg, exchangeCfg, endpoint)` directly in tests.

Follow five rules across portal and owner:

1. **Bind one client per owner.** Connect each portal to its owner using one generated client bound to the owner's address, exclusive mTLS identity, and target audience (`portal.ExchangeConfig` / `delegation.NewExchanger`). Require OIDC issuer discovery with a token endpoint. The process owns readiness, drain, and cleanup. Define [the evidence required for each delegated command](../architecture/delegated-commands.md) before writing error mappers.
2. **Validate nested write budgets.** Both portal and owner validate a write budget at startup—even on read-only routes (`portal.Portal.Writes` and `delegatedrpc.Options`). For writes, HTTP timeout must exceed portal response reserve plus owner write reserves, and the RPC deadline must exceed the owner reserve; RFC 8693 token exchange and the unary RPC share the remaining HTTP time.
3. **Forward admitted scopes and normalized keys.** Forward only the scopes admitted by the portal route's `web.ActorPolicy`. For reads, validate parameters and invoke the RPC read method. Whenever a commit is possible, use the keyed HTTP command adapter (`internal/platform/idempotency/httpcommand`), forward the normalized `Idempotency-Key`, preserve transport errors, and declare only promised business rejections.
4. **Enforce policy again in the owner.** The owner (`delegatedrpc.Main`) grants methods per calling workload (`delegation.PeerPolicy`) and enforces mandatory user scopes consistently across all entry points before handlers run. Inside the RPC handler, extract `delegation.Caller(ctx)`, resolve the product principal, and check current tenant and resource access before mutating state or disclosing results or conflicts.
5. **Validate every reply.** Supply explicit success validators (such as matching target ID or valid generated ID). Layer 2 (`internal/platform/rpc/delegation/unary`) performs token exchange, isolates outbound metadata, executes one logical call, and validates the reply. Invalid read replies map to `502 Bad Gateway`; unusable write replies leave the outcome unknown (`500 outcome_unknown`).

### Timeout classification, recovery, and rollout

Map write timeouts strictly from the [owner's transport evidence](../architecture/delegated-commands.md#who-decides-whether-a-command-ran) (`peer.Uncommitted(trailer)`):

* Return `504 Gateway Timeout` for a timed-out read, or when a write stopped before dispatch, or when the owner explicitly marked the write uncommitted.
* Missing or conflicting evidence after write dispatch leaves the outcome unknown (`500 outcome_unknown`). A failure encoding or sending the reply never proves rollback.
* After reply loss, check known resources first. Replay only with identical user, operation, parameters, and key within confirmed scope and retention—remember that replaying a write can create a missing resource, and changing a scoping parameter (such as target office or tenant) under the same key can create a duplicate reservation. Stop and reconcile on `403`, uncertain scope or retention window, or an unusable success reply.

Before rollout, verify synchronized clocks, end-to-end gRPC trailer forwarding, and that no intermediary retries non-idempotent RPCs automatically. Correlate trace ID, stage, operation, fixed public code, and evidence source in logs without leaking tokens, raw metadata, idempotency keys, or personal data. Compatible Protobuf contracts and decisions allow portal-only rollbacks while preserving durable records, receipts, pending jobs, and original keys without mass replay.

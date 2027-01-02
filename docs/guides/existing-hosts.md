# Embedding in Existing Hosts

[Building a service](../building-a-service.md) · [Quickstart](../quickstart.md) · [Runtime ADR](../decisions/012-runtime.md) · [API contracts](../decisions/004-contracts.md) · [Technology stack](../technology.md)

Use this guide to call nilshift product operations from an existing HTTP or gRPC server (for example a Kratos application), mount a complete Bearer HTTP handler, or join a host-owned PostgreSQL transaction while keeping the host framework in your consuming module.

## Host ownership contract

When embedding inside an existing application, keep the [host in charge](../decisions/012-runtime.md#host-ownership) of TLS trust, listeners, admission, timeouts, structured logging, telemetry providers, and any `*pgxpool.Pool` it supplies:

* Set a finite socket read deadline on the host HTTP server—an early HTTP/1 refusal can request connection closure while the server is still waiting for unread body bytes.
* Keep the host framework dependency in your consuming module; nilshift platform packages expose standard `net/http`, `google.golang.org/grpc`, and `pgx/v5` types.
* Never call `pool.Close()` from embedded cleanup on a borrowed pool—only the host releases borrowed trust bundles and pools.

## Assemble in four steps

### 1. Connect PostgreSQL fail-closed

Configure the host's PostgreSQL pool with verified TLS 1.3, SCRAM-SHA-256 authentication, and finite dial/query waits against the service database using its least-privilege application login. Chain `postgres.CheckAppSession(ctx, conn, owner)` after host setup on every new physical connection (`AfterConnect`) so role, search path, and primary checks hold on every connection.

### 2. Open embedded resources with `proc.Open`

Give embedded assembly a deadline-bounded startup context and a separate cleanup budget using `proc.Open` (`internal/platform/proc`). Register cleanup immediately for every resource owned by the embedded service (`scope.OnClose`, `scope.OwnCloser`). For recoverable writes, bind the write budget, validate command formats, and attach required producers once. Run schema checks once and verify registered access checks (`scope.Require` / `resources.CheckAccess`) before serving; on failure, report both setup and cleanup errors.

```go
startup, cancel := context.WithTimeout(ctx, 3*time.Second)
defer cancel()

svc, resources, err := proc.Open(startup, 2*time.Second, func(ctx context.Context, life *proc.Scope) (*invitations.Service, error) {
	svc, err := invitations.Attach(life, hostPool, teamID, timeoutMillis)
	if err != nil {
		return nil, err
	}
	checks := invitations.Checks(hostPool)
	if err := checks.Schema(ctx); err != nil {
		return nil, err
	}
	if err := life.Require(checks.Access); err != nil {
		return nil, err
	}
	return svc, nil
})
```

### 3. Serve HTTP, gRPC, or join a host transaction

Choose the integration seam that fits your host:

* **Mount a complete Bearer HTTP handler.** Build a standalone `http.Handler` with `bearer.Handler(trust, profile, routes...)` (`internal/platform/identity/bearer`) using the host's `*identity.Trust`, token profile, and protected `web.Routes`. Mount it **before** any outer router can clean paths or issue redirects; it authenticates before routing and finalizes every response once.
* **Call the product method from a host-native HTTP route.** Enforce the exact same fail-closed order yourself: verify credentials, required scopes, and product membership **before** binding request parameters or reading the body. Call the importable Go operation and [finish one response](../decisions/004-contracts.md#decision), even if a child operation was canceled while the parent HTTP request remains live. On a plain multiplexer, handle errors before sending final headers or writing a response body.
* **Embed unary gRPC authorization.** If you attach workload (`internal/platform/rpc/peer`) or delegated (`internal/platform/rpc/delegation`) unary interceptors to a host `*grpc.Server`, the host must verify method registrations, set its streaming policy (platform auth covers unary calls only), and own verified mTLS, message limits, deadlines, health registration, and graceful drain.
* **Join a host-owned PostgreSQL transaction.** Pass the host's `context.Context` and `pgx.Tx` directly into queries, updates, or job producers. Remember that inside a host transaction all results are provisional until the outer transaction commits—roll back the entire transaction on any mandatory error and reconcile the outer operation if commit confirmation is lost (see [Choose the transaction boundary](postgres-and-idempotency.md#choose-the-transaction-boundary)).

### 4. Probe readiness and drain in order

* **Readiness.** Combine the host's open-admission flag with required trust checks and `resources.CheckAccess(probeCtx)` under a fresh per-probe deadline.
* **Shutdown.** Withdraw readiness and refuse new work **at the host first**—calling `resources.Stop()` on the embedded service alone leaves host routes open.
* **Drain and release.** Wait for all active handlers, readiness probes, and background users to finish, then call `resources.Close(cleanupCtx)` under a separate cleanup deadline to release embedded resources in reverse registration order. Only the host closes borrowed pools and trust stores. If drain cannot be confirmed before the shutdown deadline, keep dependencies open until process exit.

## Verification checklist for host integration

Before replacing a managed runner or shipping an embedded host integration, verify all four behaviors on a real PostgreSQL database:

1. **Cross-transport lost-reply recovery.** Interrupt a write reply (such as an approval or invitation) after a managed API commits, then recover the exact same decision through the host endpoint **and** via a direct Go call using the same verified member, `Idempotency-Key`, input, and database.
2. **Response and durable parity.** Assert the original decision ID, unchanged pending job ID, HTTP status code, JSON response body, and `Idempotency-Replayed` indicator match across both paths.
3. **Host-owned admission drain.** Hold one admitted request in flight while starting shutdown; verify new requests are refused at the host while the admitted request completes cleanly.
4. **Borrowed pool survival.** Close the embedded `*proc.Resources` and verify the host can still execute queries on its own `*pgxpool.Pool` afterward.

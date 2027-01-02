# PostgreSQL and Idempotency

[Building a service](../building-a-service.md) · [Quickstart](../quickstart.md) · [PostgreSQL ADR](../decisions/011-postgres.md) · [Conditional editing](../architecture/conditional-editing.md) · [Dedicated reader](../operations/reader.md)

Use this guide to provision least-privilege PostgreSQL roles, manage migrations and readiness checks, pick the right transaction boundary, recover lost replies with history or receipt commands, handle optimistic revisions and deliberate resends, and rehearse schema and binary upgrades on one database.

## Provisioning and migrations

Keep `deploy/postgres.sql` beside the platform. Run it as the cluster operator to provision the database, schemas, and selected logins. The service migrator creates objects with granted schema permissions while database and schema ownership stays with the operator. Supply only the matching login to each process: business tables alone need `app`, while local email needs `app,worker` with separate grants and pools.

Embed one numbered migration sequence per service (`internal/platform/postgres/migrate`). Extend the chosen profile with receipt and product checks (`migrate.Receipts()`, `migrate.InsertColumns(...)`, `migrate.PrimaryKey(...)`, `migrate.RequiredColumn(...)`, `migrate.TablePrivileges(role, postgres.TableAccess{...})`) and inspect the combined offline plan (`--plan`) for all required roles, keys, columns, and queue/delivery grants. Add custom `VerifySQL` checks for multi-role tables, views, and domain invariants.

Copy `dev/migrations.sh` and `.squawk.toml`, install Goose and Squawk (`mise install`), and request platform features from the module root. For example, to add receipts and local application mail:

```sh
bash dev/migrations.sh add cmd/migrate/migrations receipts mail-app
bash dev/migrations.sh check cmd/migrate/migrations
go run ./cmd/migrate --plan
```

Select features by writer (`receipts`, `sessions`, `inbox`, `jobs-worker`, `jobs-app`, `mail-app`, `mail-worker`, `mail-status`, `mail-resend-delivery`, `webhooks`, `exports`):

* Applications write `receipts`, `sessions`, and `webhooks` intake receipts.
* Workers write `inbox` receipts.
* Grant enqueue and delivery creation to whichever role produces the work (`jobs-app` / `mail-app` for APIs, `jobs-worker` / `mail-worker` for workers).
* Add `mail-status` for acceptance-only status views, or `mail-resend-delivery` for tracked local Resend delivery tables, webhooks, and status views together.
* Export commands also require `receipts`.

You can add features together or in later releases. Adding mail after jobs reuses shared snapshots only when filenames and contents match; a conflicting snapshot or a no-op request fails before writing files. Verify owner, roles, file order, and checks against `--plan`, commit [platform SQL snapshots](../decisions/011-postgres.md#reusing-platform-sql), and append corrections in new migration files without editing released files.

* **Disposable Docker fixture.** `internal/platform/postgres/postgrestest` requires `deploy/postgres.sql` at the product root. It runs the service migrator over loopback with TLS 1.3 and SCRAM-SHA-256, grants runtime access after verification, and cleans up automatically. Use one role per pool. Rerunning the database's original migrator checks that release again; to rehearse an upgrade, run the replacement migrator from a separate directory on the same data.
* **Test data hygiene.** Drive user actions through the application pool and use the fixture's migrator connection only for setup and inspection (granting membership, revoking access, inspecting committed rows). Keep test SQL in the product package. Reserve explicit cluster provisioning and operator connections for multi-database tests or privileged fault injection.
* **Deployment order.** Operators provision logins and credentials, run the migrator separately, and grant initial runtime access after verification. Provision dedicated readers separately and verify rejection of missing or excess grants—even on no-op migration runs.

## Startup and readiness checks

Check only the operations each binary actually promises. A readable credential file can still be rejected by PostgreSQL. Exercise required dependencies under the process's runtime role before admission and on `/readyz`, keeping optional providers out of local recovery. Verify authoritative receipt lookups on a primary even when transactions default to read-only, excluding standbys.

| Boundary | Checks |
| --- | --- |
| Release (`postgres/migrate`) | Full schema and grants (`migrate.TablePrivileges`, `postgres.TableAccess` with table-level `Select`/`Insert` or column-level `SelectColumns`/`InsertColumns`/`Update`). Reuse single-role declarations at runtime. Reject missing or excess grants including other roles and `PUBLIC` |
| Startup (`postgres.Checks.Schema`) | Run once before access checks. Verify result types, validated constraints, insertable columns (`postgres.CheckInsertColumns`), and conflict targets; `EXPLAIN` complex writes without executing them |
| Startup and readiness (`postgres.Checks.Access`) | Exercise real projections, locks, effective column rights (`postgres.TableAccess.CheckAccess` or `postgres.CheckWriteAccess`), and whether the table accepts the columns each writer supplies. Require a writable primary for commands and required enqueues, and `postgres.CheckPrimaryAccess` for authoritative reads |
| Dedicated reader | Use `pgapi.Profile{Role: pgapi.Reader, ReaderView: ...}` or `pgpeer.Reader(view)`. Direct server builders cannot select the reader role. The profile verifies restricted grants via `postgres.CheckReaderAccess`; exercise the view without rows and add any extra access checks |
| Receipts (`command.WithReceipts`) | Combine product schema and access checks with receipt checks once per pool. Startup requires an ordinary logged table and verifies layout, constraints, immediate uniqueness, and insert plan; both phases verify writability, insert grants, and replay queries. Export commands already cover shared pools |
| Recovery-only read paths | Business records proving outcomes need no receipts. When recovery must remain available during write outages, require only lookup, necessary reads, and current authorization |

For a PostgreSQL RPC owner, run schema checks once after opening the pool, attach producers during assembly, verify product access and registered queue requirements before serving, and repeat both on readiness. Test that revoking an enqueue grant blocks cold startup and flips a running API unready until access is restored.

Reuse queue, delivery, and messaging checks across processes. Share one deadline per probe and release connections before reacquiring. Probes cannot guarantee future commits; custom transports (such as signed webhook receivers without health routes) own both checks directly.

River workers verify [retained job kinds and queues](../decisions/005-delivery-profile.md#changing-local-work) against the registry (including aliases) at startup; readiness repeats current access and dependency checks without rescanning retained jobs. Bound startup stages within the process startup timeout, bind optional diagnostics under the startup context before intake, and use fresh contexts for every probe. Readiness must not go green earlier than job client startup or subscriber iterator opening.

## Choose the transaction boundary

Bind a write budget (`postgres.DefaultWriteBudget().Bind(timeoutMillis, observer)`) once at assembly to produce a `postgres.Operation`, then select the narrowest execution path that protects your invariant:

| Need | Path |
| --- | --- |
| One current query or list | Call `db.Read(parent, phase, limit, query)` and use the callback `ctx` and `*pgx.Conn`. The bounded read reserves response time once and caps pool acquisition within `limit` |
| Several related queries | Share the callback context and connection. A shared deadline does not give a shared snapshot—use a single SQL statement or a transaction with suitable isolation when consistency across queries matters |
| Part of an existing transaction | Pass the host's `context.Context` and `pgx.Tx` directly to the query, write, or job producer. The host owns commit, rollback, and recovery of the whole operation |
| Atomic work with caller deadline | Use `postgres.Transact` or `postgres.TransactWithWriteTimeouts` |
| Ordinary single-owner change | Call `db.Update(parent, save)` on the bound `postgres.Operation`. Commits on `nil` callback error and rolls back on any error |
| Recoverable write by key | Use a [history or receipt command](#recover-a-write-by-key). Both coordinate lookup, transaction completion, and replay under one operation budget |

```go
func (s *Service) Lookup(parent context.Context, tenantID, itemID string) (Item, error) {
	return s.db.Read(parent, "get_item", 450*time.Millisecond, func(ctx context.Context, conn *pgx.Conn) (Item, error) {
		var item Item
		err := conn.QueryRow(ctx, itemSQL, tenantID, itemID).Scan(&item.ID, &item.Title, &item.Revision)
		return item, err
	})
}
```

Updates and commands reserve commit and response time from the parent context. Always execute all SQL statements and job enqueues on the supplied work context and `pgx.Tx`—acquiring a second pool connection inside a transaction can deadlock even under a single caller or commit part of a change outside the transaction.

**Inside a host transaction, results are provisional.** A second call inside the same open transaction can observe the first call's uncommitted row and report no new insert; neither call proves the row or job exists outside that transaction. Roll back the entire host transaction if any mandatory step fails, report success only after confirmed commit, and reconcile the outer operation if commit confirmation is lost.

Routes admit callers, while data owners enforce tenant, object, and action rights:

* **Read.** Enforce visibility directly in the SQL query when snapshot visibility suffices (concurrent revocation can overlap).
* **Commit.** Take a [shared lock (`FOR SHARE`) on the membership row](../operations/reader.md#membership-locks) inside the winning write transaction before mutating business state to serialize against concurrent revocation.
* **Replay.** Recheck current rights on the original object before returning a saved result or reporting an intent mismatch. After a lost insert race, run the check on the transaction that already holds the connection. Note that permission to recover a creation can differ from permission to read the current object.

Always check for and preserve an unknown write outcome (`command.IsOutcomeUnknown(err)`) **first**, even when timeout or cancellation also occurred. For RPC writes, map documented domain rejections next, then cancellation, deadlines, and other failures (`internal/platform/rpc/pgrpc`). For HTTP, use `pghttp.Problems(fallback)` so command and database errors map consistently before falling back to product errors. Without an idempotency key, require independent primary-database evidence before retrying any write.

## Recover a write by key

Validate every write budget at startup and apply it once per operation, leaving enough work time after commit, response, and portal reserves. (Direct signed webhook intake uses its own commit budget.)

### Business-history commands (`command.RunHistory`)

Use `command.RunHistory` when the product's own tables already preserve the original input and decision under a unique key for the entire recovery window (for example, an approval record binding key, reviewed revision, and confirmed decision, or an edit-history table storing every revision).

* Supply `idempotency.Scope` (tenant, principal, operation, key) and `command.Observation`.
* The product defines identifier formats, checks current access, compares intent, and elects the winner inside `DecideTx` (returning `postgres.CommitChanges` for a new write or `postgres.ReturnExisting` for a replay that survives rollback).
* An optional `Lookup` callback can resolve replays on a non-transactional connection before opening a write transaction.

```go
decision, outcome, err := command.RunHistory(ctx, s.db, command.History[Approval]{
	Scope: idempotency.Scope{
		TenantID:    s.tenantID,
		PrincipalID: member.AccountID,
		Operation:   "approvals.confirm",
		Key:         key,
	},
	Observation: command.Observation{LogMessage: "confirm_approval"},
	DecideTx: func(ctx context.Context, tx pgx.Tx) (Approval, postgres.Decision, error) {
		return s.confirmOrReplayTx(ctx, tx, member, key, input)
	},
})
```

* **Read versus replay.** Retrying a write can create a missing decision if the first attempt never committed. Once the replay window closes, use an authorized [history read](../architecture/README.md#shared-vocabulary) to inspect a retained decision by key. A `403` refusal can hide an earlier committed decision—keep the original key and reconcile with the record owner.
* **Revocation.** Separate operational membership from historical read grants explicitly. If an HTTP endpoint revokes only team membership, a separate history grant survives; if a product promises full revocation, revoke both atomically in one keyed operation and upgrade every caller that promises full revocation before issuing separate grants.

When business history alone cannot reconstruct the original decision (for example, a mutable record that retains only its latest title or status), use a standard receipt instead. History and receipt commands follow the same [lost-reply rules](#recover-a-lost-reply).

## Standard receipts: typed and explicit

`internal/platform/idempotency/command` provides two receipt-backed patterns over `app.request_receipt`:

* **Typed receipt (`command.JSON[I, T]`).** Validates the stored response and HTTP status, runs `LoadAuthorizedIntent` to authorize the original target and reconstruct intent from durable facts, verifies those facts agree with the stored intent, and compares them to the new request via `Equal`. Use this when you have a predictable JSON response and can reconstruct intent from authorized records.
* **Explicit receipt (`command.Run` + `command.Op[T]`).** Gives the product direct control over `CheckBeforeLookup`, `PrepareCandidateTx`, `ApplyWinnerTx`, and `Replay`. Use this when you need custom preparation, custom comparison ordering, or multiple historical receipt formats.

```go
var create = command.JSON[string, Created]{
	Operation: "invitations.create",
	Format: idempotency.JSON[string, Created]{
		ComparisonVersion: 1,
		ResponseVersion:   1,
		HTTPStatus:        201,
	},
	Equal: command.EqualValues[string],
}
```

### Receipt invariants and execution order

Prepare candidates without external or durable side effects because a candidate can lose a concurrent insert race. If creating a new decision requires a remote read, check for authorized replay first, release the database connection before making the network call, reserve persistence time, and arbitrate locally inside PostgreSQL.

Both receipt paths pass `acceptedAt time.Time`—the PostgreSQL `clock_timestamp()` of receipt insertion—into the winning write callback (`ApplyTx` / `ApplyWinnerTx`). For deadlines measured from acceptance, add the product duration to `acceptedAt` and persist the deadline inside that same transaction (the candidate response is already encoded). Keep the enqueue clock for deadlines measured from enqueue.

Return the confirmed result (which replaces the candidate on replay). On error, discard the result and check `command.IsOutcomeUnknown(err)` before handling timeouts. When exposing an `Idempotency-Replayed` HTTP header (`pghttp.WriteJSON`), declare it in the OpenAPI contract and send it only on authorized success; keep a custom response writer for `Location` links, polling headers, or contracts without that header. A delegated portal may only expose a replay flag confirmed by the owner.

The saved `HTTPStatus` belongs to the receipt format even for direct Go and RPC callers: if an operation requires `201` and a stored row contains `200`, recovery fails as unresolved (`idempotency.ErrUnresolved`). An internal RPC error alone never establishes rollback.

Scope receipt keys by tenant, caller, and operation. Standard receipt commands require canonical lowercase nonzero UUIDs for `TenantID`, `PrincipalID`, and `Key`; HTTP accepts a single quoted UUID in `Idempotency-Key`. Keep the request payload out of the key so changing the payload under a reused key conflicts (`422`). Define intent fields, equality, HTTP status, and format versions together so receipts remain [readable across releases](../architecture/conditional-editing.md#retention-and-release). Share the status constant with the HTTP writer, use value equality (`command.EqualValues`) only on canonicalized fields, and exclude rollout flags from stored intent.

Every receipt-backed write follows four ordered steps:

1. **Validate before lookup.** Reject malformed input and missing caller credentials before touching PostgreSQL. Concurrent inserts for the same key may wait within budget; return `409 idempotency_in_progress` only with evidence of matching execution—a lock timeout alone proves nothing.
2. **Authorize before decoding intent on replay.** On lookup hits and lost insert races, verify the saved response shape and expected HTTP status, then authorize the original target before decoding or comparing stored intent. If the target cannot be established, preserve uncertainty (`outcome_unknown`). To detect a receipt pointing at another accessible object with identical inputs after an independent restore, persist and verify the scoped key on the product row itself. Skip feature-flag and quota checks on replay.
3. **Check mutable preconditions only on the winning write.** Only the winner checks current revision, feature availability, and quota. Lock membership grants (`FOR SHARE`) through commit and atomically store receipt, quota usage, business changes, and required jobs with frozen choices, versions, and inputs. Precondition refusals roll back and leave keys unused unless explicitly recorded.
4. **Propagate mandatory enqueue errors.** Wrap required job or publication enqueues in `command.Required(...)` so an enqueue failure rolls back the entire transaction. Recheck expiry and eligibility in the worker on every attempt. Keep external provider and broker calls outside transactions and keep credentials only on the processes that use them.

## Recover a lost reply

Preserve authorized recovery lookup even while closing admission for new writes. Follow [client recovery rules](../decisions/004-contracts.md#client-recovery) using HTTP status and RFC 9457 `code` together. After a lost HTTP reply, the server may already have committed; after a lost database commit reply, even the server is uncertain. Reconcile against the primary database—a single empty read cannot establish rollback.

| Observation | Next action |
| --- | --- |
| Write confirmed with `201`, then follow-up `GET` returns `504` | Keep the confirmed ID and resume the read |
| Lost HTTP reply or `500 outcome_unknown` | Verify the original tenant, caller, operation, key, input, and replay window; repeat the identical authorized request only within guaranteed retention, otherwise stop and reconcile |
| `409 version_conflict` on a fresh key | Reread the current record and reconsider the change |
| `422 idempotency_payload_mismatch` on a reused key | Locate the original request; never generate a new key automatically |
| `403 forbidden` after revocation | Stop until access is confirmed; denial can hide an earlier committed success |
| `499 request_canceled` | A child operation or the whole request was canceled; reconcile pending writes—the status proves neither disconnect nor rollback |
| `503` during required enqueue | Investigate the failure; only confirmed rollback rules out acceptance of that attempt, and neither `503` nor `429` settles an earlier attempt |

### Changing saved receipt and job formats

Check stored intent, stored response, and job arguments separately against records written by the previous release:

* **Normalize before comparing or storing.** If an omitted interval previously meant weekly, normalize explicit `weekly` to match it so `weekly` replays cleanly while `daily` conflicts, and keep workers producing weekly output for older queued jobs.
* **Keep old readers alive.** Reuse one reader only if it preserves the old meaning (for example, an absent reason meaning no reason). Keep a versioned reader for previous formats whenever a newer reader would reject or reinterpret them, replaying the original response and ID without rewriting receipts or appending duplicate history.
* **Respect existing export bindings.** The standard export command stores the filter as receipt intent and binds operation and key separately in the job input; if an existing service wrapped intent and key together inside its filter, keep its command shape and verify both against the owner's run before returning the run ID.

Treat unknown versions, corrupt records, and broken bindings as `outcome_unknown` and retain the key for reconciliation. Once access is revoked, deny both matching and conflicting retries with `403`.

### Gradual rollout sources

For gradual feature rollouts, choose one source (or omit rollout configuration entirely):

* **Strict startup YAML** for infrequent flag changes where brief replica disagreement is acceptable; default new features off.
* **A PostgreSQL row locked by every writer through commit** when admission closure must be strictly atomic across replicas; update the row to close admission.
* **Local SDK evaluation by tenant/team** for managed percentages or segments; bound snapshot age and tolerate brief replica disagreement.

When a required rollout source is unavailable, return `503 dependency_unavailable` for new writes only—never block authorized replay.

## Conditional editing and optimistic revisions

When callers review a versioned record and submit a change (for example, revising an approved estimate or editing a reviewed document), bind target ID, reviewed revision, and proposed change into the request intent:

* **Check the revision only in the winning write.** If a second edit commits after your first save, retrying the first save's original key must still recover the original edit result rather than failing with `409 version_conflict`. Reread the record directly to display the current state.
* **Separate historical obligations from current state.** Pair an immutable edit ID (for notices or audit obligations tied to that specific change) with the parent resource ID (for current recipients), retaining the accepted version whenever historical content must be rendered later.
* **Choose history vs receipt.** When product edit history stores every save and advances once per commit, `command.RunHistory` recovers revisions without a receipt table; keep stale drafts client-side, review current state, and submit new edits under fresh keys (see [Conditional editing and recovery](../architecture/conditional-editing.md)). Enforce shared cross-record invariants (such as exclusive room or slot reservations) with PostgreSQL constraints or locks separately from per-key idempotency.

## Distinguish replay, repair, and a new request

Identical request content never identifies a separate user intent. Separate recovery of an uncertain action from a deliberate second action and from operational repair:

| Caller intent | Decision | Durable effect |
| --- | --- | --- |
| Recover an invitation creation or resend | Reauthorize the target; compare original recipient (creation) or resource ID (resend) | Replay original response (`201` creation, `202` resend) without consuming quota or queuing mail |
| Deliberately send another email | Fresh `Idempotency-Key` on the bodyless resend endpoint | Atomically commit receipt, quota slot, delivery row, and River job |
| Repair a failed external send | Reconcile provider evidence within the delivery window | Preserve original delivery ID and provider idempotency key |
| Repeat a reservation over a second transport | Match customer, resource, and key; recheck resource access | Product record holds the decision; only the winning insert queues confirmation |

For keyed operations with no request body (such as a deliberate resend), use `httpcommand.RunNoBody` alongside generated routing and Bearer authorization, validating resource IDs and mapping errors once. Verify the caller still holds read, action, and resource permissions before checking quota; an occupied quota slot returns `429` and leaves the fresh key unused. Publish new endpoints or extensions only to clients calling binaries that support them.

## Verify writes, recovery, and release upgrades

Mount your HTTP routes with the application pool against an isolated migrated PostgreSQL database, run startup checks, keep a separate control connection, and leave workers and cleanup disabled. Inspect the platform test helpers from the product root:

```sh
go doc -all ./internal/platform/identity/bearer/bearertest
go doc -all ./internal/platform/postgres/postgrestest
go doc -all ./internal/platform/web/webtest
```

Verify five end-to-end properties on every recoverable write:

1. **Authorize.** Match test issuer, client, and audience across handler and token. Configure routes, subject, scopes, and issuer-specific database grants, rebuilding requests from method, target, unquoted UUID key, and optional JSON. Missing credentials (`401`) and missing scopes (`403`) must leave zero database side effects.
2. **Disconnect (lost HTTP reply).** Use `webtest` loopback helpers to capture a fresh protected request's reply, wait for one normal handler completion, and force disconnect before the client reads the response (use HTTPS to verify TLS beyond direct calls). For a custom host, count server invocations; ensure the test client does not transparently retry a replayable request body and mask the lost reply. Confirm one completed attempt before explicitly retrying.
3. **Replay.** Compare HTTP status and resource ID against a consistent control-connection snapshot. Count rows before checking foreign links (for example, one invitation, one receipt, one pending delivery, and one available River job targeting it). Repeat the request within retention and verify identical response and unchanged row and job IDs.
4. **Contend.** Supply deadline, pool, control connection, target table, handler, and two fresh requests sharing a new key to the contention helper. Observe both sessions blocked before releasing the table barrier, then check ordered responses and single committed effects. Outside HTTP, use the barrier directly and test row-level locking separately by locking the row and observing blockers.
5. **Revoke.** Revoke access and retry with a valid token using both matching and changed input; verify `403` refusal with zero disclosure and zero state mutation.

When a product exposes multiple transports (such as direct Go and HTTP, or HTTP and RPC), repeat the same keyed decision across both entry points and compare both promised response fields and durable state. Inspect committed rows even after timeouts or unexpected responses, and verify the user's follow-up read separately (for example, reading the newly created record after re-authenticating).

HTTP reply loss still leaves the database commit acknowledged. To test **uncertain commits**, pause database replies on a dedicated proxied PostgreSQL connection; withheld bytes or missing rows mid-execution prove no outcome. Confirm the commit independently before disconnecting, then resume for reuse or shut down to close and join every session. Use real workers for execution and real brokers for redelivery, and verify production ingress and external providers separately from local simulations.

### Rehearse an upgrade on one database

Unpack the previous release from the repository root into an empty temporary directory (`git -C "$root" archive "$release" | tar -x -C "$previous"`). Running `git archive` from a subdirectory can omit `cmd/migrate`. Keep separate source trees because the test cluster caches built migrators by directory, and always append new SQL files without altering released migrations.

1. **Provision once.** Start the disposable test cluster at the product root and provision the previous release's service directory containing `cmd/migrate`. Its offline `--plan` determines database owner and runtime roles; verify the returned role configs against deployment expectations.
2. **Leave work pending.** Run the previous release's API binary from its own tree using the returned application config. Save the request, reply, receipt, and linked job ID and arguments. (Static SQL fixtures on an old schema prove compatibility only with hand-crafted data, not real previous writers.)
3. **Upgrade and verify idempotency.** Build and run the new release's migrator against the same database owner. Assert exit code `0` and the exact expected migration count, then run it a second time expecting `0` new migrations. After each run, verify expanded schema, runtime grants, unchanged committed decisions, and preserved pending jobs.
4. **Replay and execute.** Replay the original key and input through the upgraded API both before and after running the upgraded worker. Expect the original response, new permission rules honored on replay (for example, denying revoked access and restoring replay once access returns), a single job, and the exact expected durable effect (such as one credit or one notice).
5. **Rehearse the reverse path.** Pause new writes while keeping authorized recovery and worker processing active. Inspect the original job's queue, arguments, and final effect. Confirm that every rollback candidate honors current permissions and decisions, and retire writers that could omit newly required work before enabling that requirement—an older replay must never invent new side effects retroactively.

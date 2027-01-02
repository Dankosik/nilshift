# Files, Exports, and Display Caching

[Building a service](../building-a-service.md) · [Quickstart](../quickstart.md) · [Attachments](../architecture/attachments.md) · [Exports](../architecture/exports.md) · [Cache ADR](../decisions/008-cache.md) · [Cursor pagination](../architecture/get-and-cursor-pagination.md)

Use this guide to handle private S3 attachments, generate bounded asynchronous downloadable exports, coalesce and optionally cache lag-tolerant display reads in Valkey, and implement scope-bound cursor pagination.

## Private attachments (`files/s3store`, `files/fileflow`, `files/filecleanup`)

Use the [private attachment workflow](../architecture/attachments.md) (`internal/platform/files/fileflow`) for small nonempty files with known byte length and SHA-256 digest stored in private, never-versioned S3 buckets. For streaming, multipart, or different publication guarantees, use the fail-closed path-style S3 adapter (`internal/platform/files/s3store`) directly.

1. **Reserve metadata in PostgreSQL first.** Persist an immutable object key, exact content length, and SHA-256 digest alongside the product record. Recover reservations by business key or idempotency receipt, and keep user-supplied filenames separate from storage keys.
2. **Attach HTTP transfer limits once.** Call `fileflow.Attach(scope, s3Cfg, serverCfg, writeBudget, limits)` and wire handlers via `fileflow.Upload`. Before starting a transfer, reserve the full final write and reply time or the minimum request budget—whichever is longer. Lower HTTP admission limits independently of existing reservations.
3. **Keep storage I/O outside transactions.** Query the authorized target before streaming bytes to S3 and re-verify it under row lock at finalization. Record acceptance only when required; never hold a PostgreSQL transaction open during object upload or download.
4. **Authorize every download.** Set explicit publication policy. Download handlers repeat authorization after verifying object integrity, while status reads and replay responses continue to serve from PostgreSQL even during storage outages.
5. **Clean up expiring reservations.** Expose terminal object keys and next deletion times through a writable PostgreSQL view. Register the expiry transaction, preview count, and permissions check with `filecleanup.Open` and `filecleanup.Register` (`internal/platform/files/filecleanup`), beginning with [preview and recovery checks](../architecture/attachments.md#cleanup-and-late-writes).

Before release, verify recovery after a lost upload confirmation, zero disclosure after mid-transfer revocation, and eventual object deletion after late writes.

## Bounded async exports (`exports/exportjob`, `exports/exportmigrate`, `exports/exportworker`)

Use the [bounded background export workflow](../architecture/exports.md) when callers need small reproducible downloadable reports (at most 1 MiB) built asynchronously from a winning snapshot:

* **Migrations.** Embed receipts, River, application enqueue grants, and export tables in order (`bash dev/migrations.sh add <dir> receipts exports`) and verify with `exportmigrate.CommandProducer` (or `exportmigrate.AppProducer` for custom host transactions) from `internal/platform/exports/exportmigrate`.
* **Idempotent submission.** Configure `exportjob.Profile[T]` (queue, intent version, byte cap, result TTL, and filter validator) and `exportjob.Command[T]` (operation name, filter equality, access lock, replay authorization, optional admission/quota, and optional related jobs), then attach via `exportjob.AttachCommand(life, db, cmd)` (`internal/platform/exports/exportjob`). Reuse status resources identifying one request, and submit a separate export whenever the caller needs a fresh snapshot. Apply admission and quota checks only to new work.
* **Atomic state separation.** The winning transaction commits the idempotency receipt, the `app.export_runs` row, and the River generation job together: the receipt identifies the run, the run records completion beyond file expiry, and River tracks execution attempts. Open status and download queries via `exportjob.Open`, scoping both strictly to authorized owners and hiding links when unauthorized or expired.
* **Workers and reconciliation.** Register `exportworker.Workers[T]` (`internal/platform/exports/exportworker`) with a snapshot writer (`exportworker.PostgresSnapshot` and `exportworker.CSV`) and grant lock, holding access verification through publication. Newer claims supersede older ones. Check durable decisions and live claims before reconciling missing or terminal jobs—only reproducible files permit this recovery (irreversible side effects such as payment charges require provider evidence). Share generation, reconciliation, and cleanup declarations across all River leaders, and follow [Export recovery](../operations/README.md#export-recovery) for upgrades and incidents.

```go
profile := exportjob.Profile[ReportFilter]{
	Queue:          "exports",
	IntentVersion:  1,
	MaxResultBytes: 512 * 1024,
	ResultTTL:      24 * time.Hour,
	Validate:       validReportFilter,
}

startExport, err := exportjob.AttachCommand(life, db, exportjob.Command[ReportFilter]{
	Profile:         profile,
	Operation:       "reports.export",
	Equal:           equalReportFilter,
	LockAccess:      lockReportAccessTx,
	AuthorizeReplay: authorizeReportReplay,
})
```

## Display read paths, request coalescing, and Valkey caching

Read PostgreSQL directly for fresh business decisions and read-after-write flows. Measure per-replica concurrent overlap before introducing in-process request coalescing (`internal/platform/cache/sharedread`), and measure reuse before adding remote caching (`internal/platform/cache/valkeyview`). Compare latency, refusals, SQL load, write impact, and readiness against direct reads.

For lag-tolerant shared projections ([ADR 008](../decisions/008-cache.md)), follow five rules:

1. **Identify with immutable value types.** Normalize environment, service, source/history, format, tenant, visibility, locale, object ID, and every other output-affecting input into one comparable key `K`, and encode namespace and key segments via `sharedread.Key(...)`. Validate embedded identity on every cache hit (`Projection.Validate`)—concurrent typed collisions fail closed. Exclude personal fields and caller credentials from keys. Both `K` and cached value `V` must be deeply immutable value types (no pointers, slices, maps, interfaces, funcs, or channels).
2. **Authorize every reader.** Authorize protected requests before decoding input and check lookup rights before invoking the view. `Projection.AuthorizeDelivery` rechecks entitlement per reader even on cached hits, absence, or authorized source loads; allow unconditional delivery only for permanently public data.
3. **Size around cold starts.** Assume cold caches across overlapping deployment replicas. Where possible keep pool load concurrency below display participant slots below HTTP concurrency, reserving PostgreSQL connections via `pgview.Attach(life, pool, reserve)` (`internal/platform/cache/pgview`) for per-reader authorization checks, writes, direct reads, and `/readyz` (a single connection or HTTP slot leaves no reserve). Limits bound occupancy without guaranteeing admission or preventing database locks.
4. **Share one source per pool.** Create one `*sharedread.Source` per PostgreSQL pool at startup (`pgview.Attach` or `sharedread.Attach`)—creating a separate source per view multiplies database load ceilings. Even with a reserve, allow at least one concurrent load and cap `Projection.Participants` per view. Callers can cancel independently; without an external cache, a later reader can still join an older in-flight load. Each replica awaits unfinished shared loads during shutdown.
5. **Attach Valkey fail-open.** Disable raw Redis driver logs at process startup or install a redacting logger for all Redis clients (`internal/platform/cache/redis`). Attach Valkey once via `valkeyview.Attach` and `valkeyview.JSON[V](client, ttl)` (`internal/platform/cache/valkeyview`) with TLS verification, standard short timeouts, and a least-privilege ACL allowing only `GET` and `SET` in the display namespace. Leave budget after cache lookup for fallback source reads, fill within remaining time, budget final authorization and response writing separately, and use positive whole-millisecond TTLs. Writes leave cached copies intact and late fills can follow commits (see the [Optional display cache runbook](../operations/README.md#optional-display-cache)).

```go
source, err := pgview.Attach(life, pool, 2)
if err != nil {
	return nil, err
}
cacheClient, err := valkeyview.Attach(life, cfg.Valkey)
if err != nil {
	return nil, err
}
view, err := sharedread.New(source, sharedread.Projection[CatalogKey, CatalogCard]{
	Name:              "catalog_card",
	Participants:      16,
	LoadTimeout:       500 * time.Millisecond,
	KeyParts:          catalogKeyParts,
	AuthorizeDelivery: authorizeCatalogDelivery,
	Load:              loadCatalogCard,
	Validate:          validateCatalogCard,
}, valkeyview.JSON[CatalogCard](cacheClient, 30*time.Second))
```

## Scope-bound cursor pagination (`pagination`, `pagination/cursor`)

For paginated `GET` lists ([GET and cursor pagination](../architecture/get-and-cursor-pagination.md)), seal continuation tokens with `internal/platform/pagination/cursor` (`cursor.New`, using 32-byte AES-256-GCM keys and deterministic JSON AAD) and build list readers with `internal/platform/pagination` (`pagination.List[T, P, C]`):

* Bind every cursor's AAD scope `C` to caller authorization scope, tenant, filter parameters, and sort order so a cursor minted for one query or caller fails closed on any other request.
* Use strict optional single-value query parameter parsing at the HTTP edge.
* Let `List.Reader` apply the `size + 1` lookahead query pattern, enforce `1 <= DefaultSize <= MaxSize`, and issue expiring opaque `NextToken` values extracted via `Position`.

```go
codec, err := cursor.New[ItemPos, ListScope](512, activeKey, previousKey)
if err != nil {
	return nil, err
}
reader, err := (pagination.List[Item, ItemPos, ListScope]{
	Codec:       codec,
	DefaultSize: 25,
	MaxSize:     100,
	Lifetime:    15 * time.Minute,
	Position:    func(it Item) ItemPos { return ItemPos{CreatedAt: it.CreatedAt, ID: it.ID} },
}).Reader(scopeFromQuery, loadPage)
```

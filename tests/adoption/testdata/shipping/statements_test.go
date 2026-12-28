//go:build integration

package shipping

import (
	"context"
	"embed"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/exportjob"
	"example.com/backend/internal/platform/exportjob/migrate"
	"example.com/backend/internal/platform/exportworker"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

//go:embed migrations/*.sql
var migrations embed.FS

func TestStatements(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	cluster := pgtest.Start(t)
	cluster.Prepare(t, "shipping", "app,worker")
	opts := exportmigrate.CommandProducer("shipping", migrate.Input{FS: migrations})
	opts.Config = cluster.Config("shipping_migrator")
	_, err := migrate.Run(ctx, opts)
	check(err)
	admin, err := pgx.Connect(ctx, cluster.AdminDSN("shipping"))
	check(err)
	defer admin.Close(ctx)
	exec := func(sql string, args ...any) { t.Helper(); _, err := admin.Exec(ctx, sql, args...); check(err) }
	exec("REVOKE INSERT ON app.request_receipt FROM shipping_app")
	if _, err := migrate.Run(ctx, opts); !errors.Is(err, migrate.ErrPostconditions) {
		t.Fatalf("missing receipt grant accepted: %v", err)
	}
	exec("GRANT INSERT ON app.request_receipt TO shipping_app")
	exec("GRANT UPDATE(input) ON app.export_runs TO shipping_worker")
	if _, err := migrate.Run(ctx, opts); !errors.Is(err, migrate.ErrPostconditions) {
		t.Fatalf("mutable filter accepted: %v", err)
	}
	exec("REVOKE UPDATE(input) ON app.export_runs FROM shipping_worker")
	exec("ALTER TABLE app.export_runs ALTER COLUMN input DROP NOT NULL")
	if _, err := migrate.Run(ctx, opts); !errors.Is(err, migrate.ErrPostconditions) {
		t.Fatalf("optional filter accepted: %v", err)
	}
	exec("ALTER TABLE app.export_runs ALTER COLUMN input SET NOT NULL")
	for _, drift := range []struct{ change, restore string }{
		{"status SET DEFAULT 'failed'", "status SET DEFAULT 'pending'"},
		{"created_at SET DEFAULT statement_timestamp()", "created_at SET DEFAULT clock_timestamp()"},
	} {
		exec("ALTER TABLE app.export_runs ALTER COLUMN " + drift.change)
		if _, err := migrate.Run(ctx, opts); !errors.Is(err, migrate.ErrPostconditions) {
			t.Errorf("accepted %s: %v", drift.change, err)
		}
		exec("ALTER TABLE app.export_runs ALTER COLUMN " + drift.restore)
	}
	if n, err := migrate.Run(ctx, opts); n != 0 || err != nil {
		t.Fatalf("no-op %d %v", n, err)
	}
	actor := exportjob.Actor{TenantID: uuid.NewV7().String(), UserID: uuid.NewV7().String()}
	exec("INSERT INTO app.warehouse_access(tenant_id,user_id,warehouse,download) VALUES ($1,$2,'north',true)", actor.TenantID, actor.UserID)
	exec(`INSERT INTO app.shipments VALUES ($1,'north','2026-03-01',2),($1,'north','2026-03-02',4),($1,'south','2026-03-01',8)`, actor.TenantID)
	appConfig := cluster.Config("shipping_app")
	appConfig.MaxConns = 1
	app, err := postgres.NewPool(ctx, "shipping", appConfig)
	check(err)
	defer app.Close()
	if _, err := exportjob.Open(app, statements, nil); err == nil {
		t.Fatal("reader without policy")
	}
	work, err := postgres.NewWorkerPool(ctx, "shipping", cluster.Config("shipping_worker"))
	check(err)
	t.Cleanup(work.Close)
	var handler http.Handler
	check(command.CheckSchema(ctx, app))
	life, err := proc.Assemble(func(s *proc.Scope) error { var err error; handler, err = routes(s, app, actor); return err })
	check(err)
	defer life.Close(ctx)
	check(life.CheckAccess(ctx))
	server := httptest.NewServer(handler)
	defer server.Close()
	key := uuid.NewV7().String()
	request := func(method, path string, status int) string {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, method, server.URL+path, http.NoBody)
		check(err)
		if method == http.MethodPost {
			req.Header.Set("Idempotency-Key", `"`+key+`"`)
		}
		res := probe.Send(req, 1024)
		check(res.Err)
		if res.Status != status {
			t.Fatalf("%s %s: %d want %d", method, path, res.Status, status)
		}
		return string(res.Body)
	}
	const path = "/statements/north/2026-03-01"
	id := request("POST", path, 202)
	request("POST", "/statements/north/2026-03-02", 422)
	status := "/statements/" + id
	if request("GET", status, 200) != "pending false" {
		t.Fatal("missing pending statement")
	}
	request("GET", status+"/file", 409)
	await := func(query string) { t.Helper(); pgtest.AwaitSQL(t, admin, 12*time.Second, 20*time.Millisecond, query) }
	await(`SELECT count(*)=1 AND bool_and(r.intent_version=7 AND j.args=jsonb_build_object('export_id',r.export_id))
 FROM app.export_runs r JOIN app.river_job j ON r.river_job_id=j.id JOIN app.request_receipt c
 ON c.response=jsonb_build_object('export_id',r.export_id)
 AND r.input->'request'=jsonb_build_object('operation',c.operation,'key',c.idempotency_key)
 AND r.input->'filter'='{"warehouse":"north","day":"2026-03-01"}'::jsonb`)
	run := func(s exportworker.Snapshot[filter]) (func(), <-chan struct{}) {
		t.Helper()
		registry := jobs.NewRegistry()
		workers := exportworker.Workers[filter]{
			Pool: work, Profile: statements, Concurrency: 1, Every: time.Second, BatchSize: 8, Snapshot: s, LockPermission: allowed,
		}
		check(workers.Register(registry))
		run, stop := context.WithCancel(ctx)
		done := make(chan struct{})
		var runErr error
		go func() { defer close(done); runErr = jobs.Run(run, work, registry) }()
		shutdown := func() { stop(); <-done }
		t.Cleanup(func() {
			shutdown()
			if runErr != nil {
				t.Errorf("worker: %v", runErr)
			}
		})
		return shutdown, done
	}
	ready, release := make(chan struct{}), make(chan struct{})
	compute := exportworker.PostgresSnapshot(work, writeStatement)
	stopFirst, stopped := run(func(ctx context.Context, actor exportjob.Actor, f filter, dst io.Writer) (time.Time, error) {
		at, err := compute(ctx, actor, f, dst)
		if err != nil {
			return at, err
		}
		close(ready)
		select {
		case <-release:
			return at, exportworker.ErrAccessRevoked
		case <-ctx.Done():
			return at, ctx.Err()
		}
	})
	select {
	case <-ready:
	case <-stopped:
		t.Fatal("worker exited before computing the first statement")
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	exec("UPDATE app.shipments SET units=17 WHERE warehouse='north' AND shipped_on='2026-03-01'")
	exec("UPDATE app.river_job SET state='available' WHERE kind='generate_export'")
	run(compute)
	await(`SELECT status='succeeded' AND expires_at-finalized_at=interval '12 hours'
 AND result_bytes=convert_to(E'units\n17\n','UTF8') FROM app.export_runs`)
	close(release)
	stopFirst()
	await(`SELECT state='completed' AND attempt=2 FROM app.river_job WHERE kind='generate_export'`)
	if request("GET", status, 200) != "succeeded true" || request("GET", status+"/file", 200) != "units\n17\n" {
		t.Fatal("wrong statement")
	}
	runs, err := exportjob.Open(app, statements, access)
	check(err)
	for _, foreign := range []exportjob.Actor{
		{TenantID: actor.TenantID, UserID: uuid.NewV7().String()},
		{TenantID: uuid.NewV7().String(), UserID: actor.UserID},
	} {
		exec("INSERT INTO app.warehouse_access(tenant_id,user_id,warehouse,download) VALUES ($1,$2,'north',true)", foreign.TenantID, foreign.UserID)
		if _, err := runs.Status(ctx, foreign, id); !errors.Is(err, pgx.ErrNoRows) {
			t.Fatalf("foreign status: %v", err)
		}
		if file, err := runs.File(ctx, foreign, id); !errors.Is(err, pgx.ErrNoRows) || file != nil {
			t.Fatalf("foreign download: %v", err)
		}
	}
	exec("UPDATE app.warehouse_access SET download=false")
	state, err := runs.Status(ctx, actor, id)
	check(err)
	if !state.Available || state.CanDownload {
		t.Fatal("live file and download permission must be independent")
	}
	if request("GET", status, 200) != "succeeded false" {
		t.Fatal("download advertised without permission")
	}
	request("GET", status+"/file", 404)
	request("POST", path, 404)
	first, next := key, uuid.NewV7().String()
	key = next
	request("POST", path, 404)
	key = first
	exec("INSERT INTO app.warehouse_access(tenant_id,user_id,warehouse,download) VALUES ($1,$2,'south',true)", actor.TenantID, actor.UserID)
	request("POST", "/statements/south/2026-03-01", 404)
	exec("DELETE FROM app.warehouse_access WHERE tenant_id=$1 AND user_id=$2 AND warehouse='south'", actor.TenantID, actor.UserID)
	exec("UPDATE app.warehouse_access SET download=true")
	lockGrant, err := admin.Begin(ctx)
	check(err)
	defer func() { _ = postgres.Rollback(ctx, lockGrant) }()
	_, err = lockGrant.Exec(ctx, "SELECT FROM app.warehouse_access WHERE tenant_id=$1 AND user_id=$2 AND warehouse='north' FOR UPDATE", actor.TenantID, actor.UserID)
	check(err)
	if request("POST", path, 202) != id {
		t.Fatal("replay blocked on row lock or returned a different export")
	}
	check(lockGrant.Rollback(ctx))
	exec(`UPDATE app.export_runs SET created_at=created_at-interval '1 day',snapshot_at=snapshot_at-interval '1 day',
 finalized_at=finalized_at-interval '1 day',expires_at=expires_at-interval '1 day'`)
	request("GET", status+"/file", 410)
	await("SELECT count(*)=1 AND bool_and(result_bytes IS NULL AND cleaned_at>=expires_at AND size_bytes=9) FROM app.export_runs")
	if request("POST", path, 202) != id || request("GET", status, 200) != "succeeded false" {
		t.Fatal("lost acceptance or status after cleanup")
	}
	request("GET", status+"/file", 410)
	key = next
	other := request("POST", path, 202)
	if other == id {
		t.Fatal("different requests shared a run")
	}
	key = first
	for _, wrong := range []string{uuid.NewV7().String(), other} {
		exec("UPDATE app.request_receipt SET response=jsonb_build_object('export_id',$1::text) WHERE idempotency_key=$2", wrong, key)
		request("POST", path, 500)
	}
	exec("UPDATE app.request_receipt SET response=jsonb_build_object('export_id',$1::text) WHERE idempotency_key=$2", id, key)
	exec(`UPDATE app.export_runs SET input=jsonb_set(input,'{request,operation}','"other.operation"') WHERE export_id=$1`, id)
	request("POST", path, 500)
	exec(`UPDATE app.export_runs SET input=jsonb_set(input,'{request,operation}','"shipping.statement"') WHERE export_id=$1`, id)
	exec(`UPDATE app.export_runs SET input=jsonb_set(input,'{filter,day}','"2026-03-02"') WHERE export_id=$1`, id)
	request("POST", path, 500)
	exec(`UPDATE app.export_runs SET input=jsonb_set(input,'{filter,day}','"2026-03-01"') WHERE export_id=$1`, id)
	exec(`UPDATE app.export_runs SET input=input-'request' WHERE export_id=$1`, id)
	request("POST", path, 500)
	exec(`UPDATE app.export_runs SET input=jsonb_set(input,'{request}',jsonb_build_object('operation','shipping.statement','key',$2::text)) WHERE export_id=$1`, id, key)
	exec(`UPDATE app.request_receipt SET intent='{"warehouse":"","day":"bad"}' WHERE idempotency_key=$1`, key)
	request("POST", path, 500)
	exec(`UPDATE app.request_receipt SET intent='{"warehouse":"north","day":"2026-03-01"}' WHERE idempotency_key=$1`, key)
	if request("POST", path, 202) != id {
		t.Fatal("lost original acceptance")
	}

	var submit exportjob.Submit[filter]
	rawLife, err := proc.Assemble(func(s *proc.Scope) error {
		var err error
		submit, err = exportjob.Attach(s, app, statements)
		return err
	})
	check(err)
	defer rawLife.Close(ctx)
	check(rawLife.CheckAccess(ctx))
	rawID := uuid.NewV7().String()
	rawFilter := filter{Warehouse: "north", Day: "2026-03-01"}
	check(postgres.Transact(ctx, app, func(tx pgx.Tx) error {
		return submit(ctx, tx, rawID, actor, rawFilter)
	}))
	await(`SELECT count(*)=1 AND bool_and(NOT (input ? 'request') AND input->'filter'='{"warehouse":"north","day":"2026-03-01"}'::jsonb)
 FROM app.export_runs WHERE export_id='` + rawID + `'`)
	if err := runs.VerifyReceipt(ctx, app, actor, rawID, func(saved filter) bool { return saved == rawFilter }); err != nil {
		t.Fatalf("layer 1 VerifyReceipt failed: %v", err)
	}
	if err := runs.VerifyReceipt(ctx, app, actor, rawID, func(saved filter) bool { return saved.Day == "2026-03-02" }); !errors.Is(err, idempotency.ErrUnresolved) {
		t.Fatalf("mismatched filter VerifyReceipt = %v, want %v", err, idempotency.ErrUnresolved)
	}
	if err := runs.VerifyReceipt(ctx, app, exportjob.Actor{TenantID: actor.TenantID, UserID: uuid.NewV7().String()}, rawID, func(saved filter) bool { return saved == rawFilter }); !errors.Is(err, idempotency.ErrUnresolved) {
		t.Fatalf("foreign owner VerifyReceipt = %v, want %v", err, idempotency.ErrUnresolved)
	}
	if err := runs.VerifyReceipt(ctx, app, actor, uuid.NewV7().String(), func(saved filter) bool { return saved == rawFilter }); !errors.Is(err, idempotency.ErrUnresolved) {
		t.Fatalf("missing run VerifyReceipt = %v, want %v", err, idempotency.ErrUnresolved)
	}
}

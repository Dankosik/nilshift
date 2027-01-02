//go:build integration

package database_test

import (
	"context"
	"errors"
	"testing"
	"testing/fstest"
	"time"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/fixtures/pgtest"
)

func testTableContract(t *testing.T, c *pgtest.Cluster) {
	c.Prepare(t, "meter", "app,worker")
	admin := connect(t, c.AdminDSN("meter"))
	access := postgres.TableAccess{Table: "app.trips", Select: true, Insert: true, Update: []string{"metres"}}
	summary := postgres.TableAccess{Table: "app.summary", Select: true}
	parcelSelect := []string{"id", "weight"}
	parcelInsert := []string{"id", "weight"}
	parcelUpdate := []string{"weight"}
	parcels := postgres.TableAccess{
		Table:         "app.parcels",
		SelectColumns: parcelSelect,
		InsertColumns: parcelInsert,
		Update:        parcelUpdate,
	}
	parcelsCheck := migrate.TablePrivileges("worker", parcels)
	parcelSelect[0], parcelInsert[0], parcelUpdate[0] = "secret", "secret", "secret"
	parcels = postgres.TableAccess{
		Table:         "app.parcels",
		SelectColumns: []string{"id", "weight"},
		InsertColumns: []string{"id", "weight"},
		Update:        []string{"weight"},
	}
	labels := postgres.TableAccess{
		Table:         "app.labels",
		SelectColumns: []string{"id", "title"},
		InsertColumns: []string{"id", "title"},
	}
	base := migrate.Options{
		Owner: "meter", Roles: []string{"app", "worker"}, Config: c.Config("meter_migrator"),
		Base: migrate.Input{FS: fstest.MapFS{"00001_trips.sql": &fstest.MapFile{Data: []byte(`-- +goose Up
 CREATE TABLE app.trips (tenant uuid, trip uuid, metres bigint NOT NULL, PRIMARY KEY (tenant,trip));
 CREATE TABLE app.summary (id uuid PRIMARY KEY);
 CREATE TABLE app.parcels (id uuid PRIMARY KEY, weight bigint NOT NULL, secret text);
 CREATE TABLE app.labels (id uuid PRIMARY KEY, title text NOT NULL);
 GRANT SELECT, INSERT, UPDATE(metres) ON app.trips TO meter_worker;
 GRANT SELECT ON app.summary TO meter_worker;
 GRANT SELECT(id, weight), INSERT(id, weight), UPDATE(weight) ON app.parcels TO meter_worker;
 GRANT SELECT(id, title), INSERT(id, title) ON app.labels TO meter_worker;
`)}}},
	}
	opts := base.WithChecks(
		migrate.TablePrivileges("worker", access),
		migrate.TablePrivileges("worker", summary),
		parcelsCheck,
		migrate.TablePrivileges("worker", labels),
		migrate.PrimaryKey("app.trips", "tenant", "trip"),
		migrate.RequiredColumn("app.trips", "metres", "bigint"),
	)
	release := func(applied int, want error) {
		t.Helper()
		if n, err := migrate.Run(t.Context(), opts); n != applied || !errors.Is(err, want) {
			t.Fatalf("release got %d %v, want %d %v", n, err, applied, want)
		}
	}
	release(1, nil)
	for _, bad := range []postgres.TableAccess{
		{Table: "app.trips", Select: true, Insert: true, Update: []string{"metres", "missing"}},
		{Table: "app.parcels", SelectColumns: []string{"id", "missing"}, InsertColumns: []string{"id", "weight"}, Update: []string{"weight"}},
		{Table: "app.parcels", SelectColumns: []string{"id", "weight"}, InsertColumns: []string{"id", "missing"}, Update: []string{"weight"}},
		{Table: "app.labels", Select: true, InsertColumns: []string{"id", "title"}},
		{Table: "app.labels", SelectColumns: []string{"id", "title"}, Insert: true},
	} {
		badOpts := base.WithChecks(migrate.TablePrivileges("worker", bad))
		if n, err := migrate.Run(t.Context(), badOpts); n != 0 || !errors.Is(err, migrate.ErrPostconditions) {
			t.Fatalf("mismatched TablePrivileges(%+v) got %d %v, want 0 ErrPostconditions", bad, n, err)
		}
	}
	sql(t, admin, "CREATE ROLE meter_reader")
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	workerCfg := c.Config("meter_worker")
	workerCfg.MaxConns = 1
	pool, err := postgres.NewWorkerPool(ctx, "meter", workerCfg)
	check(t, err)
	defer pool.Close()
	check(t, access.CheckAccess(ctx, pool))
	check(t, summary.CheckAccess(ctx, pool))
	check(t, parcels.CheckAccess(ctx, pool))
	check(t, labels.CheckAccess(ctx, pool))
	for _, denied := range []postgres.TableAccess{
		{Table: "app.trips"},
		{Table: "app.missing", Select: true},
		{Table: "app.trips", Select: true, Update: []string{"missing"}},
		{Table: "app.parcels", SelectColumns: []string{"id", "missing"}},
		{Table: "app.parcels", InsertColumns: []string{"id", "missing"}},
		{Table: "app.parcels", SelectColumns: []string{"id", "secret"}},
		{Table: "app.parcels", InsertColumns: []string{"id", "secret"}},
		{Table: "app.labels", Select: true},
		{Table: "app.labels", Insert: true},
	} {
		if err := denied.CheckAccess(ctx, pool); !errors.Is(err, postgres.ErrTarget) {
			t.Fatalf("CheckAccess(%+v) = %v, want ErrTarget", denied, err)
		}
	}
	_, err = pool.Exec(ctx, "SET default_transaction_read_only = on")
	check(t, err)
	check(t, summary.CheckAccess(ctx, pool))
	check(t, (postgres.TableAccess{Table: "app.parcels", SelectColumns: []string{"id", "weight"}}).CheckAccess(ctx, pool))
	for _, writeSpec := range []postgres.TableAccess{
		access,
		parcels,
		labels,
		{Table: "app.parcels", InsertColumns: []string{"id"}},
		{Table: "app.parcels", Update: []string{"weight"}},
	} {
		if err := writeSpec.CheckAccess(ctx, pool); !errors.Is(err, postgres.ErrTarget) {
			t.Fatalf("read-only CheckAccess(%+v) = %v, want ErrTarget", writeSpec, err)
		}
	}
	_, err = pool.Exec(ctx, "RESET default_transaction_read_only")
	check(t, err)
	check(t, access.CheckAccess(ctx, pool))
	check(t, parcels.CheckAccess(ctx, pool))
	for _, d := range []struct{ change, repair string }{
		{"ALTER TABLE app.trips SET UNLOGGED", "ALTER TABLE app.trips SET LOGGED"},
		{"ALTER TABLE app.trips ENABLE ROW LEVEL SECURITY", "ALTER TABLE app.trips DISABLE ROW LEVEL SECURITY"},
		{"GRANT UPDATE ON app.trips TO meter_worker", "REVOKE UPDATE ON app.trips FROM meter_worker; GRANT UPDATE(metres) ON app.trips TO meter_worker"},
		{"GRANT UPDATE(id) ON app.summary TO meter_worker", "REVOKE UPDATE(id) ON app.summary FROM meter_worker"},
		{"GRANT DELETE ON app.trips TO meter_worker", "REVOKE DELETE ON app.trips FROM meter_worker"},
		{"GRANT REFERENCES ON app.trips TO meter_worker", "REVOKE REFERENCES ON app.trips FROM meter_worker"},
		{"GRANT SELECT ON app.trips TO meter_worker WITH GRANT OPTION", "REVOKE GRANT OPTION FOR SELECT ON app.trips FROM meter_worker"},
		{"GRANT UPDATE(metres) ON app.trips TO meter_worker WITH GRANT OPTION", "REVOKE GRANT OPTION FOR UPDATE(metres) ON app.trips FROM meter_worker"},
		{"GRANT SELECT ON app.trips TO PUBLIC", "REVOKE SELECT ON app.trips FROM PUBLIC"},
		{"GRANT SELECT(tenant) ON app.trips TO PUBLIC", "REVOKE SELECT(tenant) ON app.trips FROM PUBLIC"},
		{"GRANT SELECT(tenant) ON app.trips TO meter_reader", "REVOKE SELECT(tenant) ON app.trips FROM meter_reader"},
		{"GRANT SELECT ON app.trips TO meter_reader", "REVOKE SELECT ON app.trips FROM meter_reader"},
		{"GRANT SELECT(tenant) ON app.trips TO meter_app", "REVOKE SELECT(tenant) ON app.trips FROM meter_app"},
		{"GRANT SELECT ON app.parcels TO meter_worker", "REVOKE SELECT ON app.parcels FROM meter_worker; GRANT SELECT(id, weight) ON app.parcels TO meter_worker"},
		{"GRANT INSERT ON app.parcels TO meter_worker", "REVOKE INSERT ON app.parcels FROM meter_worker; GRANT INSERT(id, weight) ON app.parcels TO meter_worker"},
		{"GRANT SELECT ON app.labels TO meter_worker", "REVOKE SELECT ON app.labels FROM meter_worker; GRANT SELECT(id, title) ON app.labels TO meter_worker"},
		{"GRANT INSERT ON app.labels TO meter_worker", "REVOKE INSERT ON app.labels FROM meter_worker; GRANT INSERT(id, title) ON app.labels TO meter_worker"},
		{"GRANT SELECT(secret) ON app.parcels TO meter_worker", "REVOKE SELECT(secret) ON app.parcels FROM meter_worker"},
		{"GRANT INSERT(secret) ON app.parcels TO meter_worker", "REVOKE INSERT(secret) ON app.parcels FROM meter_worker"},
		{"GRANT SELECT(id) ON app.parcels TO meter_worker WITH GRANT OPTION", "REVOKE GRANT OPTION FOR SELECT(id) ON app.parcels FROM meter_worker"},
		{"GRANT INSERT(id) ON app.parcels TO meter_worker WITH GRANT OPTION", "REVOKE GRANT OPTION FOR INSERT(id) ON app.parcels FROM meter_worker"},
		{"GRANT INSERT(id) ON app.parcels TO PUBLIC", "REVOKE INSERT(id) ON app.parcels FROM PUBLIC"},
		{"GRANT INSERT(id) ON app.parcels TO meter_reader", "REVOKE INSERT(id) ON app.parcels FROM meter_reader"},
		{"ALTER TABLE app.trips DROP CONSTRAINT trips_pkey", "ALTER TABLE app.trips ADD PRIMARY KEY(tenant,trip)"},
		{"ALTER TABLE app.trips DROP CONSTRAINT trips_pkey, ADD PRIMARY KEY(trip,tenant)", "ALTER TABLE app.trips DROP CONSTRAINT trips_pkey, ADD PRIMARY KEY(tenant,trip)"},
		{"ALTER TABLE app.trips DROP CONSTRAINT trips_pkey, ADD PRIMARY KEY(tenant,trip) DEFERRABLE", "ALTER TABLE app.trips DROP CONSTRAINT trips_pkey, ADD PRIMARY KEY(tenant,trip)"},
		{"ALTER TABLE app.trips ALTER COLUMN metres TYPE integer", "ALTER TABLE app.trips ALTER COLUMN metres TYPE bigint"},
		{"ALTER TABLE app.trips ALTER COLUMN metres DROP NOT NULL; ALTER TABLE app.trips ADD CONSTRAINT required NOT NULL metres NOT VALID", "ALTER TABLE app.trips VALIDATE CONSTRAINT required"},
	} {
		sql(t, admin, d.change)
		release(0, migrate.ErrPostconditions)
		check(t, access.CheckAccess(ctx, pool))
		check(t, summary.CheckAccess(ctx, pool))
		check(t, parcels.CheckAccess(ctx, pool))
		check(t, labels.CheckAccess(ctx, pool))
		sql(t, admin, d.repair)
		release(0, nil)
	}
	for _, priv := range []struct {
		target        postgres.TableAccess
		revoke, grant string
	}{
		{access, "REVOKE SELECT ON app.trips FROM meter_worker", "GRANT SELECT ON app.trips TO meter_worker"},
		{access, "REVOKE INSERT ON app.trips FROM meter_worker", "GRANT INSERT ON app.trips TO meter_worker"},
		{access, "REVOKE UPDATE(metres) ON app.trips FROM meter_worker", "GRANT UPDATE(metres) ON app.trips TO meter_worker"},
		{summary, "REVOKE SELECT ON app.summary FROM meter_worker", "GRANT SELECT ON app.summary TO meter_worker"},
		{parcels, "REVOKE SELECT(weight) ON app.parcels FROM meter_worker", "GRANT SELECT(weight) ON app.parcels TO meter_worker"},
		{parcels, "REVOKE INSERT(weight) ON app.parcels FROM meter_worker", "GRANT INSERT(weight) ON app.parcels TO meter_worker"},
		{parcels, "REVOKE UPDATE(weight) ON app.parcels FROM meter_worker", "GRANT UPDATE(weight) ON app.parcels TO meter_worker"},
	} {
		sql(t, admin, priv.revoke)
		release(0, migrate.ErrPostconditions)
		if err := priv.target.CheckAccess(ctx, pool); !errors.Is(err, postgres.ErrTarget) {
			t.Fatalf("%s: got %v, want ErrTarget", priv.revoke, err)
		}
		sql(t, admin, priv.grant)
		release(0, nil)
		check(t, priv.target.CheckAccess(ctx, pool))
	}
}

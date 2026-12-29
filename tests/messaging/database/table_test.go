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

func TestTableContract(t *testing.T) {
	c := pgtest.Start(t)
	c.Prepare(t, "meter", "app,worker")
	admin := connect(t, c.AdminDSN("meter"))
	access := postgres.TableAccess{Table: "app.trips", Select: true, Insert: true, Update: []string{"metres"}}
	summary := postgres.TableAccess{Table: "app.summary", Select: true}
	opts := migrate.Options{
		Owner: "meter", Roles: []string{"app", "worker"}, Config: c.Config("meter_migrator"),
		Base: migrate.Input{FS: fstest.MapFS{"00001_trips.sql": &fstest.MapFile{Data: []byte(`-- +goose Up
 CREATE TABLE app.trips (tenant uuid, trip uuid, metres bigint NOT NULL, PRIMARY KEY (tenant,trip));
 CREATE TABLE app.summary (id uuid PRIMARY KEY);
 GRANT SELECT, INSERT, UPDATE(metres) ON app.trips TO meter_worker;
 GRANT SELECT ON app.summary TO meter_worker;
`)}}},
		Checks: []migrate.Check{
			migrate.TablePrivileges("worker", access),
			migrate.TablePrivileges("worker", summary),
			migrate.PrimaryKey("app.trips", "tenant", "trip"),
			migrate.RequiredColumn("app.trips", "metres", "bigint"),
		},
	}
	release := func(applied int, want error) {
		t.Helper()
		if n, err := migrate.Run(t.Context(), opts); n != applied || !errors.Is(err, want) {
			t.Fatalf("release got %d %v, want %d %v", n, err, applied, want)
		}
	}
	release(1, nil)
	badCol := opts
	badCol.Checks = []migrate.Check{migrate.TablePrivileges("worker", postgres.TableAccess{
		Table: "app.trips", Select: true, Insert: true, Update: []string{"metres", "missing"},
	})}
	if n, err := migrate.Run(t.Context(), badCol); n != 0 || !errors.Is(err, migrate.ErrPostconditions) {
		t.Fatalf("missing update column got %d %v, want 0 ErrPostconditions", n, err)
	}
	sql(t, admin, "CREATE ROLE meter_reader")
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	pool, err := postgres.NewWorkerPool(ctx, "meter", c.Config("meter_worker"))
	check(t, err)
	defer pool.Close()
	check(t, access.CheckAccess(ctx, pool))
	check(t, summary.CheckAccess(ctx, pool))
	if err := (postgres.TableAccess{Table: "app.trips"}).CheckAccess(ctx, pool); !errors.Is(err, postgres.ErrTarget) {
		t.Fatal("empty access requirements accepted")
	}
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

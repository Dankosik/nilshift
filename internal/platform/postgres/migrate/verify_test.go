package migrate_test

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"testing/fstest"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
)

func TestPlanChecks(t *testing.T) {
	input := func(name, query string) migrate.Input {
		return migrate.Input{FS: fstest.MapFS{name: &fstest.MapFile{Data: []byte("-- +goose Up\nSELECT 1;")}}, VerifySQL: query}
	}
	opts := migrate.Options{
		Owner: "lab", Roles: []string{"app"},
		Base:  input("00001_base.sql", "SELECT true"),
		Extra: []migrate.Input{input("00002_extra.sql", " "), input("00003_extension.sql", "SELECT true")},
	}.WithChecks(
		migrate.Check{Name: "catalog.keys", SQL: "SELECT true"},
		migrate.RequiredColumn("app.trips", "recorded_at", "timestamp with time zone"),
		migrate.InsertColumns("app.trips", "metres"),
		migrate.TablePrivileges("app", postgres.TableAccess{
			Table:         "app.holds",
			SelectColumns: []string{"id", "status"},
			InsertColumns: []string{"id", "sku"},
			Update:        []string{"status"},
		}),
	)
	plan, err := opts.Plan()
	invalid := opts
	invalid.Owner = "redaction-canary\nsecret"
	if _, err := invalid.Plan(); !errors.Is(err, migrate.ErrSources) || strings.Contains(err.Error(), "redaction-canary") {
		t.Fatalf("invalid owner plan = %v, want redacted ErrSources", err)
	}
	if _, err := migrate.Run(t.Context(), invalid); !errors.Is(err, migrate.ErrSources) || strings.Contains(err.Error(), "redaction-canary") {
		t.Fatalf("invalid owner run = %v, want redacted ErrSources", err)
	}
	if err != nil || plan.Owner != "lab" || !slices.Equal(plan.Checks, []string{"app_indexes", "runtime_roles", "Base.VerifySQL", "Extra[1].VerifySQL", "catalog.keys", "app.trips.recorded_at.required", "app.trips.insert_columns", "app.holds.app_privileges"}) {
		t.Fatalf("plan: %+v, %v", plan, err)
	}
	for _, incomplete := range []migrate.Check{
		migrate.TablePrivileges(" ", postgres.TableAccess{Table: "app.trips", Select: true}),
		migrate.RequiredColumn(" app.trips", "metres", "bigint"),
		migrate.PrimaryKey(" app.trips", "id"),
	} {
		if incomplete.SQL != "" {
			t.Errorf("expected empty SQL for invalid check %q", incomplete.Name)
		}
	}
	for _, c := range []migrate.Check{
		{Name: "catalog.keys", SQL: "SELECT false"},
		{Name: "runtime_roles", SQL: "SELECT true"},
		{Name: "app_indexes", SQL: "SELECT true"},
		{Name: "redaction-canary\nsecret", SQL: "SELECT true"},
		{Name: "blank", SQL: " "},
		{Name: "catalog..keys", SQL: "SELECT true"},
		{Name: "catalog.", SQL: "SELECT true"},
		migrate.TablePrivileges("", postgres.TableAccess{Table: "app.trips", Select: true}),
		migrate.TablePrivileges(" ", postgres.TableAccess{Table: "app.trips", Select: true}),
		migrate.TablePrivileges("worker", postgres.TableAccess{Table: "app.trips", Select: true}),
		migrate.TablePrivileges("app", postgres.TableAccess{Table: "app.trips"}),
		migrate.RequiredColumn("app.trips", "", "bigint"),
		migrate.RequiredColumn(" app.trips", "metres", "bigint"),
		migrate.RequiredColumn("app.trips", "metres", " "),
		migrate.RequiredColumn("app.trips", "metres", " bigint"),
		migrate.InsertColumns("app.orders"),
		migrate.InsertColumns("app.orders", "id", "id"),
		migrate.InsertColumns("app.orders", " id"),
		migrate.PrimaryKey("app.trips"),
		migrate.PrimaryKey(" app.trips", "id"),
		migrate.PrimaryKey("app.trips", "id", ""),
		migrate.PrimaryKey("app.trips", "id", "id"),
		migrate.PrimaryKey("app.trips", " id "),
	} {
		bad := opts.WithChecks(c)
		if _, err := bad.Plan(); !errors.Is(err, migrate.ErrSources) || strings.Contains(err.Error(), "redaction-canary") {
			t.Errorf("plan accepted %q: %v", c.Name, err)
		}
	}

	worker := migrate.Options{Owner: "lab", Roles: []string{"worker"}, Base: opts.Base}
	for _, invalid := range []migrate.Options{
		worker.WithChecks(migrate.Receipts()),
		worker.WithChecks(migrate.Sessions()),
		opts.WithChecks(migrate.Inbox()),
	} {
		if _, err := invalid.Plan(); !errors.Is(err, migrate.ErrSources) {
			t.Errorf("invalid profile plan: %v", err)
		}
	}
	combined := opts.WithChecks()
	combined.Roles[0] = "worker"
	combined.Extra[0].VerifySQL = "SELECT false"
	if opts.Roles[0] != "app" || opts.Extra[0].VerifySQL != " " {
		t.Fatal("editing one profile changed another")
	}
}

func TestRiverPrivileges(t *testing.T) {
	opts := migrate.Options{
		Owner: "lab", Roles: []string{"worker"},
		Base: migrate.Input{FS: fstest.MapFS{
			"00001_river.sql": {Data: []byte("-- +goose Up\nSELECT 1;")},
		}, VerifySQL: "SELECT true"},
	}.WithChecks(migrate.Check{Name: "catalog.keys", SQL: "SELECT true"})
	privileges := migrate.Check{Name: "river.worker", Requires: "worker", SQL: "SELECT true"}
	opts.River = migrate.River{Apply: noopRiver, Privileges: privileges}
	plan, err := opts.Plan()
	if err != nil || !plan.River || !slices.Equal(plan.Checks, []string{"app_indexes", "runtime_roles", "Base.VerifySQL", "river.worker", "catalog.keys"}) {
		t.Fatalf("plan: %+v, %v", plan, err)
	}
	argsOnly := migrate.PrimaryKey("app.trips", "id")
	argsOnly.Name, argsOnly.SQL = "", ""
	for _, invalid := range []migrate.River{
		{Apply: noopRiver},
		{Privileges: privileges},
		{Privileges: migrate.Check{Name: "river.worker"}},
		{Privileges: migrate.Check{SQL: "SELECT true"}},
		{Privileges: migrate.Check{Requires: "worker"}},
		{Privileges: argsOnly},
		{Apply: noopRiver, Privileges: migrate.Check{Name: "river.worker", SQL: "SELECT true"}},
		{Apply: noopRiver, Privileges: migrate.Check{Name: "river.app", Requires: "app", SQL: "SELECT true"}},
		{Apply: noopRiver, Privileges: migrate.Check{Name: "river.worker", Requires: "worker", SQL: " "}},
		{Apply: noopRiver, Privileges: migrate.Check{Requires: "worker", SQL: "SELECT true"}},
		{Apply: noopRiver, Privileges: migrate.Check{Name: "runtime_roles", Requires: "worker", SQL: "SELECT true"}},
		{Apply: noopRiver, Privileges: migrate.Check{Name: "catalog.keys", Requires: "worker", SQL: "SELECT true"}},
	} {
		opts.River = invalid
		if _, err := opts.Plan(); !errors.Is(err, migrate.ErrSources) {
			t.Errorf("plan with invalid River %+v: %v", invalid, err)
		}
	}
}

func TestWithChecks(t *testing.T) {
	base := migrate.Options{
		Owner: "lab", Roles: []string{"app", "worker"},
		Base: migrate.Input{FS: fstest.MapFS{
			"00001_base.sql": {Data: []byte("-- +goose Up\nSELECT 1;")},
		}},
	}.WithChecks(migrate.Receipts())
	opts := base.WithChecks(migrate.Inbox(), migrate.Receipts(), migrate.Sessions(), migrate.Inbox())
	plan, err := opts.Plan()
	if err != nil || !slices.Equal(plan.Checks, []string{"app_indexes", "runtime_roles", "receipts", "inbox", "sessions"}) {
		t.Fatalf("plan: %+v, %v", plan, err)
	}
	shared := base.WithChecks(migrate.Check{Name: "first", SQL: "SELECT true"}, migrate.Check{Name: "second", SQL: "SELECT true"})
	left := shared.WithChecks(migrate.Check{Name: "left", SQL: "SELECT true"})
	right := shared.WithChecks(migrate.Check{Name: "right", SQL: "SELECT true"})
	leftPlan, err := left.Plan()
	if err != nil || !slices.Equal(leftPlan.Checks, []string{"app_indexes", "runtime_roles", "receipts", "first", "second", "left"}) {
		t.Fatalf("left plan mutated by sibling WithChecks: %+v, %v", leftPlan, err)
	}
	rightPlan, err := right.Plan()
	if err != nil || !slices.Equal(rightPlan.Checks, []string{"app_indexes", "runtime_roles", "receipts", "first", "second", "right"}) {
		t.Fatalf("right plan: %+v, %v", rightPlan, err)
	}
	conflict := migrate.Receipts()
	conflict.Requires = "worker"
	key := migrate.PrimaryKey("app.trips", "id")
	unbound := migrate.Check{Name: key.Name, SQL: key.SQL}
	for _, invalid := range []migrate.Options{
		base.WithChecks(conflict),
		base.WithChecks(migrate.Check{Name: "receipts", Requires: "app", SQL: "SELECT true"}),
		base.WithChecks(key, migrate.PrimaryKey("app.trips", "tenant_id", "id")),
		base.WithChecks(key, unbound),
		base.WithChecks(unbound, key),
	} {
		if _, err := invalid.Plan(); !errors.Is(err, migrate.ErrSources) {
			t.Errorf("conflicting checks: %v", err)
		}
	}
}

func TestBuiltInACLChecksIgnoreDroppedColumns(t *testing.T) {
	for _, check := range []migrate.Check{migrate.Receipts(), migrate.Sessions(), migrate.Inbox()} {
		_, after, ok := strings.Cut(check.SQL, "aclexplode(")
		if !ok {
			t.Fatalf("%s missing aclexplode", check.Name)
		}
		_, attACL, ok := strings.Cut(after, "aclexplode(")
		if !ok {
			t.Fatalf("%s missing column attacl check", check.Name)
		}
		where, _, _ := strings.Cut(attACL, "AND (")
		normalized := strings.Join(strings.Fields(where), " ")
		if !strings.Contains(normalized, "attnum > 0 AND NOT") || !strings.Contains(normalized, "attisdropped") {
			t.Errorf("%s column ACL check must filter attnum > 0 AND NOT attisdropped: %s", check.Name, normalized)
		}
	}
	if !strings.Contains(migrate.Inbox().SQL, "privilege_type <> 'SELECT'") {
		t.Error("inbox worker table check lost diagnostic column SELECT exception")
	}
}

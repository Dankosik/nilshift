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
		Base:   input("00001_base.sql", "SELECT true"),
		Extra:  []migrate.Input{input("00002_extra.sql", " "), input("00003_extension.sql", "SELECT true")},
		Checks: []migrate.Check{{Name: "catalog.keys", SQL: "SELECT true"}},
	}
	plan, err := opts.Plan()
	invalid := opts
	invalid.Owner = "redaction-canary\nsecret"
	if _, err := invalid.Plan(); !errors.Is(err, migrate.ErrSources) || strings.Contains(err.Error(), "redaction-canary") {
		t.Fatalf("invalid owner plan = %v, want redacted ErrSources", err)
	}
	if _, err := migrate.Run(t.Context(), invalid); !errors.Is(err, migrate.ErrSources) || strings.Contains(err.Error(), "redaction-canary") {
		t.Fatalf("invalid owner run = %v, want redacted ErrSources", err)
	}
	if err != nil || plan.Owner != "lab" || !slices.Equal(plan.Checks, []string{"app_indexes", "runtime_roles", "Base.VerifySQL", "Extra[1].VerifySQL", "catalog.keys"}) {
		t.Fatalf("plan: %+v, %v", plan, err)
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
		migrate.TablePrivileges("worker", postgres.TableAccess{Table: "app.trips", Select: true}),
		migrate.TablePrivileges("app", postgres.TableAccess{Table: "app.trips"}),
		migrate.TablePrivileges("app", postgres.TableAccess{Table: "app.trips", Update: []string{""}}),
		migrate.TablePrivileges("app", postgres.TableAccess{Select: true}),
		migrate.RequiredColumn("app.trips", "", "bigint"),
		migrate.RequiredColumn("app.trips", "metres", " "),
		migrate.PrimaryKey("app.trips"),
		migrate.PrimaryKey("app.trips", "id", ""),
		migrate.PrimaryKey("app.trips", " id "),
	} {
		bad := opts
		bad.Checks = append(bad.Checks, c)
		if _, err := bad.Plan(); !errors.Is(err, migrate.ErrSources) || strings.Contains(err.Error(), "redaction-canary") {
			t.Errorf("plan accepted %q: %v", c.Name, err)
		}
		if _, err := migrate.Run(t.Context(), bad); !errors.Is(err, migrate.ErrSources) || strings.Contains(err.Error(), "redaction-canary") {
			t.Errorf("run accepted %q: %v", c.Name, err)
		}
	}

	worker := migrate.Options{Owner: "lab", Roles: []string{"worker"}, Base: opts.Base}
	for _, invalid := range []migrate.Options{
		migrate.WithReceiptVerification(worker),
		migrate.WithSessionVerification(worker),
		migrate.WithInboxVerification(opts),
	} {
		if _, err := invalid.Plan(); !errors.Is(err, migrate.ErrSources) {
			t.Errorf("invalid profile plan: %v", err)
		}
		if _, err := migrate.Run(t.Context(), invalid); !errors.Is(err, migrate.ErrSources) {
			t.Errorf("invalid profile startup: %v", err)
		}
	}
	combined := migrate.WithSessionVerification(migrate.WithReceiptVerification(opts))
	combined.Roles[0] = "worker"
	combined.Extra[0].VerifySQL = "SELECT false"
	combined.Checks[0].SQL = "SELECT false"
	if opts.Roles[0] != "app" || opts.Extra[0].VerifySQL != " " || opts.Checks[0].SQL == "SELECT false" {
		t.Fatal("editing one profile changed another")
	}
}

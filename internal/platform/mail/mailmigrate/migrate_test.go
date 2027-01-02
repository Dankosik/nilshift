package mailmigrate_test

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"testing/fstest"

	"example.com/backend/internal/platform/internal/tablecheck"
	"example.com/backend/internal/platform/jobs/jobsmigrate"
	"example.com/backend/internal/platform/mail/mailmigrate"
	"example.com/backend/internal/platform/postgres/migrate"
)

func TestAppProducerPlan(t *testing.T) {
	base := migrate.Input{FS: fstest.MapFS{
		"00001_orders.sql": &fstest.MapFile{Data: []byte("-- +goose Up\nSELECT 1;")},
	}}
	extra := migrate.Input{FS: fstest.MapFS{
		"00002_river.sql": &fstest.MapFile{Data: []byte("-- +goose Up\nSELECT 2;")},
	}}
	opts := mailmigrate.AppProducer("orders", base, extra).WithChecks(migrate.Receipts())
	plan, err := opts.Plan()
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"app_indexes", "runtime_roles", "river.app_producer", "mail.app_producer", "mail.schema", "receipts"}
	if opts.Owner != "orders" || !plan.River || !slices.Equal(plan.Roles, []string{"app", "worker"}) ||
		!slices.Equal(plan.Files, []string{"00001_orders.sql", "00002_river.sql"}) || !slices.Equal(plan.Checks, want) {
		t.Fatalf("unexpected mail migration plan for %q: %+v", opts.Owner, plan)
	}
	added := []migrate.Check{migrate.PrimaryKey("app.orders", "id")}
	keyed := opts.WithChecks(added...)
	added[0] = migrate.Inbox()
	withInbox := opts.WithChecks(added...)
	plan.Checks[3] = "changed"
	plan.Roles[0] = "worker"
	for _, tc := range []struct {
		opts   migrate.Options
		checks []string
	}{
		{opts, want},
		{keyed, append(want, "app.orders.primary_key")},
		{withInbox, append(want, "inbox")},
	} {
		got, err := tc.opts.Plan()
		if err != nil || !slices.Equal(got.Checks, tc.checks) || !slices.Equal(got.Roles, []string{"app", "worker"}) {
			t.Fatalf("plan %+v, %v, want checks %v and app, worker roles", got, err, tc.checks)
		}
	}
}

func TestProfileComposition(t *testing.T) {
	input := migrate.Input{FS: fstest.MapFS{
		"00001_river.sql": &fstest.MapFile{Data: []byte("-- +goose Up\nSELECT 1;")},
	}}
	dispatch := mailmigrate.WorkerProducer("dispatch", input)
	split := dispatch.WithChecks(migrate.Inbox()).WithChecks(migrate.Inbox())
	plan, err := split.Plan()
	if err != nil || !plan.River || !slices.Equal(plan.Roles, []string{"worker"}) ||
		!slices.Equal(plan.Checks, []string{"app_indexes", "runtime_roles", "river.worker", "mail.worker_producer", "mail.schema", "inbox"}) {
		t.Fatalf("split worker: %+v, %v", plan, err)
	}
	one, err := mailmigrate.AppProducer("lab", input).Plan()
	if err != nil || !slices.Equal(one.Checks, []string{"app_indexes", "runtime_roles", "river.app_producer", "mail.app_producer", "mail.schema"}) {
		t.Fatalf("single directory: %+v, %v", one, err)
	}
	riverOnly := jobsmigrate.AppProducer("lab", input)
	riverOnly.Roles = []string{"worker"}
	if _, err := riverOnly.Plan(); !errors.Is(err, migrate.ErrSources) {
		t.Fatalf("river.app_producer accepted worker-only roles: %v", err)
	}
	droppedApp := mailmigrate.AppProducer("lab", input)
	droppedApp.Roles = []string{"worker"}
	droppedApp.River = jobsmigrate.WorkerOnly()
	if _, err := droppedApp.Plan(); !errors.Is(err, migrate.ErrSources) {
		t.Fatalf("mail.app_producer accepted worker-only roles: %v", err)
	}
}

func TestVerifySchemaSQLUsesSharedCatalogPredicates(t *testing.T) {
	if !strings.Contains(mailmigrate.VerifySchemaSQL, "pg_catalog.pg_class c WHERE c.oid='app.mail_deliveries'::regclass") ||
		!strings.Contains(mailmigrate.VerifySchemaSQL, tablecheck.OwnedSQL) {
		t.Fatal("VerifySchemaSQL must check ownership via tablecheck.OwnedSQL on aliased pg_class c")
	}
	if !strings.Contains(mailmigrate.VerifySchemaSQL, tablecheck.ValidatedNotNullSQL) {
		t.Fatal("VerifySchemaSQL must verify NOT NULL via tablecheck.ValidatedNotNullSQL")
	}
}

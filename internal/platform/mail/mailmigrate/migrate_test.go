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

func TestProfilePlans(t *testing.T) {
	base := migrate.Input{FS: fstest.MapFS{
		"00001_orders.sql": &fstest.MapFile{Data: []byte("-- +goose Up\nSELECT 1;")},
	}}
	extra := migrate.Input{FS: fstest.MapFS{
		"00002_river.sql": &fstest.MapFile{Data: []byte("-- +goose Up\nSELECT 2;")},
	}}
	appOpts := mailmigrate.AppProducer("orders", base, extra).WithChecks(migrate.Receipts())
	appPlan, err := appOpts.Plan()
	if err != nil || appOpts.Owner != "orders" || !appPlan.River || !slices.Equal(appPlan.Roles, []string{"app", "worker"}) ||
		!slices.Equal(appPlan.Files, []string{"00001_orders.sql", "00002_river.sql"}) ||
		!slices.Equal(appPlan.Checks, []string{"app_indexes", "runtime_roles", "river.app_producer", "mail.app_producer", "mail.schema", "receipts"}) {
		t.Fatalf("unexpected app producer plan for %q: %+v, %v", appOpts.Owner, appPlan, err)
	}
	one, err := mailmigrate.AppProducer("lab", extra).Plan()
	if err != nil || !slices.Equal(one.Checks, []string{"app_indexes", "runtime_roles", "river.app_producer", "mail.app_producer", "mail.schema"}) {
		t.Fatalf("single directory app producer: %+v, %v", one, err)
	}
	workerPlan, err := mailmigrate.WorkerProducer("dispatch", extra).WithChecks(migrate.Inbox()).Plan()
	if err != nil || !workerPlan.River || !slices.Equal(workerPlan.Roles, []string{"worker"}) ||
		!slices.Equal(workerPlan.Checks, []string{"app_indexes", "runtime_roles", "river.worker", "mail.worker_producer", "mail.schema", "inbox"}) {
		t.Fatalf("worker producer plan: %+v, %v", workerPlan, err)
	}
	droppedApp := mailmigrate.AppProducer("lab", extra)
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

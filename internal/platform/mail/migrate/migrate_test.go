package mailmigrate_test

import (
	"errors"
	"slices"
	"testing"
	"testing/fstest"

	"example.com/backend/internal/platform/mail/migrate"
	"example.com/backend/internal/platform/postgres/migrate"
)

func TestAppProducerPlan(t *testing.T) {
	base := migrate.Input{FS: fstest.MapFS{
		"00001_orders.sql": &fstest.MapFile{Data: []byte("-- +goose Up\nSELECT 1;")},
	}}
	extra := migrate.Input{FS: fstest.MapFS{
		"00002_river.sql": &fstest.MapFile{Data: []byte("-- +goose Up\nSELECT 2;")},
	}}
	opts := mailmigrate.AppProducer("orders", base, extra)
	plan, err := opts.Plan()
	if err != nil {
		t.Fatal(err)
	}
	if opts.Owner != "orders" || !plan.River || !slices.Equal(plan.Roles, []string{"app", "worker"}) ||
		!slices.Equal(plan.Files, []string{"00001_orders.sql", "00002_river.sql"}) {
		t.Fatalf("unexpected mail migration plan for %q: %+v", opts.Owner, plan)
	}
}

func TestProfileComposition(t *testing.T) {
	input := migrate.Input{FS: fstest.MapFS{
		"00001_river.sql": &fstest.MapFile{Data: []byte("-- +goose Up\nSELECT 1;")},
	}}
	dispatch := mailmigrate.WorkerProducer("dispatch", input)
	split := migrate.WithInboxVerification(migrate.WithInboxVerification(dispatch))
	plan, err := split.Plan()
	if err != nil || !plan.River || !slices.Equal(plan.Roles, []string{"worker"}) ||
		!slices.Equal(plan.Checks, []string{"app_indexes", "runtime_roles", "river.worker", "mail.worker_producer", "mail.schema", "inbox"}) {
		t.Fatalf("split worker: %+v, %v", plan, err)
	}
	app := migrate.Options{Owner: "lab", Roles: []string{"app"}, Base: input}
	for _, invalid := range []migrate.Options{migrate.WithReceiptVerification(dispatch), migrate.WithSessionVerification(dispatch), migrate.WithInboxVerification(app)} {
		if _, err := invalid.Plan(); !errors.Is(err, migrate.ErrSources) {
			t.Errorf("invalid profile plan: %v", err)
		}
		if _, err := migrate.Run(t.Context(), invalid); !errors.Is(err, migrate.ErrSources) {
			t.Errorf("invalid profile startup: %v", err)
		}
	}
	local := mailmigrate.AppProducer("lab", input, migrate.Input{VerifySQL: "SELECT true"})
	combined := migrate.WithSessionVerification(migrate.WithReceiptVerification(local))
	combined.Roles[0] = "worker"
	combined.Extra[0].VerifySQL = "SELECT false"
	combined.Checks[0].SQL = "SELECT false"
	if local.Roles[0] != "app" || local.Extra[0].VerifySQL != "SELECT true" || local.Checks[0].SQL == "SELECT false" {
		t.Fatal("editing one profile changed another")
	}
	one, err := mailmigrate.AppProducer("lab", input).Plan()
	if err != nil || !slices.Equal(one.Checks, []string{"app_indexes", "runtime_roles", "river.app_producer", "mail.app_producer", "mail.schema"}) {
		t.Fatalf("single directory: %+v, %v", one, err)
	}
	droppedApp := mailmigrate.AppProducer("lab", input)
	droppedApp.Roles = []string{"worker"}
	droppedApp.Checks = droppedApp.Checks[1:]
	if _, err := droppedApp.Plan(); !errors.Is(err, migrate.ErrSources) {
		t.Fatalf("mail.app_producer accepted worker-only roles: %v", err)
	}
}

//go:build integration

package adoption_test

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/platform/jobs/jobsmigrate"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/adoptiontest"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestOutboxAdoption(t *testing.T) {
	_, dir := prepareProduct(t, productSpec{src: "testdata/shipment", dst: "shipment"})
	deps := strings.Fields(run(t, dir, "go", "list", "-mod=readonly", "-deps", "./shipment"))
	adoptiontest.Paths(deps).Reject(t, "github.com/nats-io/", "github.com/pressly/goose/", "example.com/backend/")

	db := pgtest.Start(t)
	db.Prepare(t, "dispatch", "app,worker")
	cfg := db.Config("dispatch_migrator")
	cfg.MaxConns = 1
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	migrator, err := postgres.NewMigrationPool(ctx, "dispatch", cfg)
	check(t, err)
	defer migrator.Close()
	check(t, jobsmigrate.Apply(ctx, migrator))
	for _, name := range []string{"schema.sql", "enqueue_app.sql"} {
		_, err := migrator.Exec(ctx, string(read(t, filepath.Join(dir, "internal", "platform", "jobs", "jobsmigrate", name))))
		check(t, err)
	}
	_, err = migrator.Exec(ctx, `CREATE TABLE app.dispatched (
		shipment text PRIMARY KEY, event_id uuid NOT NULL UNIQUE,
		job_id bigint NOT NULL UNIQUE, binding bytea NOT NULL CHECK(octet_length(binding)=32));
		GRANT INSERT ON app.dispatched TO dispatch_app;
		GRANT SELECT ON app.dispatched TO dispatch_worker`)
	check(t, err)
	writeRoleConfigs(t, db, "dispatch", filepath.Join(dir, "shipment"), "app", "worker")
	adoptiontest.RunGoTest(t, dir, []string{"-mod=readonly", "-race", "-count=1", "-tags=integration", "./shipment"},
		adoptiontest.RequiredTest{Package: "example.org/acme/shipment", Test: "TestVerifiedDispatch"})
}

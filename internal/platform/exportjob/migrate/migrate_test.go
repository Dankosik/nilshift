package exportmigrate_test

import (
	"slices"
	"testing"
	"testing/fstest"

	"example.com/backend/internal/platform/exportjob/migrate"
	"example.com/backend/internal/platform/postgres/migrate"
)

func TestProducerRequiresRiverSnapshot(t *testing.T) {
	files := fstest.MapFS{
		"00003_exports.sql": &fstest.MapFile{Data: []byte("-- +goose Up\nSELECT 1;")},
	}
	opts := exportmigrate.AppProducer("shipping", migrate.Input{FS: files})
	if _, err := opts.Plan(); err == nil {
		t.Fatal("missing queue snapshot")
	}
	files["00001_river.sql"] = &fstest.MapFile{Data: []byte("-- +goose Up\nSELECT 2;")}
	plan, err := opts.Plan()
	if err != nil || !plan.River || !slices.Equal(plan.Roles, []string{"app", "worker"}) || !slices.Equal(plan.Files, []string{"00001_river.sql", "00003_exports.sql"}) {
		t.Fatalf("plan %+v: %v", plan, err)
	}
	cmdOpts := exportmigrate.CommandProducer("shipping", migrate.Input{FS: files})
	cmdPlan, err := cmdOpts.Plan()
	if err != nil || !cmdPlan.River || !slices.Equal(cmdPlan.Roles, []string{"app", "worker"}) ||
		len(cmdPlan.Checks) != len(plan.Checks)+1 || !slices.Contains(cmdPlan.Checks, "receipts") ||
		!slices.ContainsFunc(cmdOpts.Checks, func(c migrate.Check) bool {
			return c.Name == "receipts" && c.Requires == "app" && c.SQL == migrate.VerifyReceiptSQL
		}) {
		t.Fatalf("command plan %+v checks=%v: %v", cmdPlan, cmdPlan.Checks, err)
	}
}

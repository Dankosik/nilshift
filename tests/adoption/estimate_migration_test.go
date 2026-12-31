//go:build integration

package adoption_test

import (
	"context"
	"encoding/json/v2"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/postgres/postgrestest"
)

func copyEstimates(t *testing.T, version string) string {
	t.Helper()
	return copyEstimatesFrom(t, "../..", version)
}

func copyEstimatesFrom(t *testing.T, root, version string) string {
	t.Helper()
	dir := t.TempDir()
	for _, path := range []string{"LICENSE", "go.mod", "go.sum", "deploy/postgres.sql"} {
		write(t, dir+"/"+path, read(t, filepath.Join(root, path)))
	}
	platform := filepath.Join(root, "internal/platform")
	source := filepath.Join(root, "tests/adoption/testdata/estimates")
	check(t, os.CopyFS(dir+"/internal/platform", os.DirFS(platform)))
	check(t, os.CopyFS(dir, os.DirFS(source)))
	producer := filepath.Join(platform, "jobs/producer")
	copyOperation(t, dir, producer, "estimates", "approval", "current", "service")
	switch version {
	case "previous":
		copyOperation(t, dir, producer, "estimates", "checks")
	case "v1":
		for _, path := range []string{
			"cmd/migrate/main.go", "estimatehttp/management.go", "estimatehttp/internal/manage",
			"estimates/management_test.go", "estimates/rollout_test.go",
		} {
			check(t, os.RemoveAll(dir+"/"+path))
		}
		check(t, os.CopyFS(dir, os.DirFS(source+"-v1")))
	case "v2":
		copyOperation(t, dir, producer, "estimates", "checks", "management")
	default:
		t.Fatal("unknown estimates release")
	}
	return dir
}

func startEstimates(t *testing.T, dir string) (*postgrestest.Cluster, *postgrestest.Database) {
	t.Helper()
	cluster := postgrestest.StartCluster(t, dir, nil)
	db := cluster.Provision(t, dir)
	return cluster, db
}

func TestEstimateMigration(t *testing.T) {
	_, db := startEstimates(t, copyEstimates(t, "v1"))
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	admin := db.MigratorConn(t)
	_, err := admin.Exec(ctx, `
		INSERT INTO app.estimates (tenant_id, id, revision, amount_minor)
			VALUES (uuidv7(), uuidv7(), 1, 1500);
		INSERT INTO app.estimate_access (tenant_id, estimate_id, employee_id, can_approve)
			SELECT tenant_id, id, uuidv7(), true FROM app.estimates`)
	check(t, err)
	app, err := postgres.NewPool(ctx, "estimates", db.App)
	check(t, err)
	defer app.Close()
	var allowed bool
	check(t, app.QueryRow(ctx, `SELECT can_approve FROM app.estimates e
		JOIN app.estimate_access a ON (e.tenant_id,e.id)=(a.tenant_id,a.estimate_id)
		FOR SHARE OF e, a`).Scan(&allowed))
	if !allowed {
		t.Fatal("missing initial approval permission")
	}
	for _, query := range []string{
		"UPDATE app.estimates SET revision=2",
		"UPDATE app.estimate_access SET can_approve=true",
		"DELETE FROM app.estimate_approvals",
	} {
		_, err = app.Exec(ctx, query)
		if !postgres.IsInsufficientPrivilege(err) {
			t.Fatalf("expected insufficient privilege for %s, got %v", query, err)
		}
	}
}

func TestEstimateMigrationFresh(t *testing.T) {
	db := postgrestest.Start(t, "testdata/estimates/cmd/migrate")
	if got := db.Migrate(t); got != "applied=0" {
		t.Fatalf("reapplying V2 returned %q", got)
	}
}

func TestEstimateMigrationPlan(t *testing.T) {
	dir := "testdata/estimates"
	var plan migrate.Plan
	check(t, json.Unmarshal([]byte(run(t, dir, "go", "run", "./cmd/migrate", "--plan")), &plan))
	files := []string{"00001_river.sql", "00002_enqueue_app.sql", "00003_estimates.sql", "00004_management.sql", "00005_receipts.sql"}
	checks := []string{
		"app_indexes", "runtime_roles", "river.app_producer",
		"app.estimates.primary_key", "app.estimate_access.primary_key", "app.estimate_approvals.primary_key",
		"app.estimate_approvals.app_privileges", "approval_history",
		"app.estimates.app_privileges", "app.estimate_access.can_manage.required", "management_permissions", "receipts",
	}
	if plan.Owner != "estimates" || !plan.River || !slices.Equal(plan.Roles, []string{"app", "worker"}) ||
		!slices.Equal(plan.Files, files) || !slices.Equal(plan.Checks, checks) {
		t.Fatalf("unexpected estimate migration plan %+v", plan)
	}
}

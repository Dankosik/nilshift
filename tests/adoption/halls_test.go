//go:build integration

package adoption_test

import (
	"encoding/json/v2"
	"path/filepath"
	"slices"
	"testing"

	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/tests/fixtures/adoptiontest"
)

func copyHalls(t *testing.T, root string) string {
	t.Helper()
	_, dir := prepareProduct(t, productSpec{
		root:   root,
		module: "example.org/halls",
		files:  []string{"deploy/postgres.sql"},
		src:    filepath.Join(root, "tests", "adoption", "testdata", "halls"),
		beforeRewrite: func(root, dir string) {
			copyOperation(t, dir, root+"/internal/platform/idempotency/command", "halls", "halls_rename", "halls_access")
		},
	})
	return dir
}

func checkHallPlan(t *testing.T, dir string, files, checks []string) {
	t.Helper()
	raw := run(t, dir, "go", "run", "-mod=readonly", "./cmd/migrate", "--plan")
	var plan migrate.Plan
	check(t, json.Unmarshal([]byte(raw), &plan))
	if plan.Owner != "halls" || !slices.Equal(plan.Roles, []string{"app"}) || plan.River ||
		!slices.Equal(plan.Files, files) || !slices.Equal(plan.Checks, checks) {
		t.Fatalf("unexpected hall migration plan %s", raw)
	}
}

var hallFiles = []string{"00001_receipts.sql", "00002_halls.sql"}

var hallChecks = []string{
	"app_indexes", "runtime_roles", "receipts", "hall_schema", "app.hall.primary_key",
	"app.hall.name.required", "app.hall.revision.required", "app.hall.app_privileges",
	"app.hall_editor.primary_key", "app.hall_editor.account_id.required", "app.hall_editor.app_privileges",
}

func TestHallsEditor(t *testing.T) {
	dir := copyHalls(t, "../..")
	checkHallPlan(t, dir, hallViewerFiles, hallViewerChecks)
	cluster := postgrestest.StartCluster(t, dir, nil)
	db := cluster.Provision(t, dir)
	if got := db.Migrate(t); got != "applied=0" {
		t.Fatalf("repeat migration returned %q", got)
	}
	control := db.MigratorConn(t)
	assertHallHistory(t, control, hallViewerFiles)
	runHallTest(t, cluster, dir, "TestEditor")
	tag, err := control.Exec(t.Context(), `DELETE FROM app.hall_editor
		WHERE tenant_id=$1 AND hall_id=$2 AND account_id=$3`, hallGrant(t, dir)...)
	check(t, err)
	if tag.RowsAffected() != 1 {
		t.Fatal("expected to remove one editor grant")
	}
	runHallTest(t, cluster, dir, "TestDenied")
}

func hallGrant(t *testing.T, dir string) []any {
	t.Helper()
	var saved struct {
		Editor struct{ TenantID, AccountID string }
		Input  struct {
			HallID string `json:"hall_id"`
		}
	}
	check(t, json.Unmarshal(read(t, dir+"/decision.json"), &saved))
	return []any{saved.Editor.TenantID, saved.Input.HallID, saved.Editor.AccountID}
}

func runHallTest(t *testing.T, cluster *postgrestest.Cluster, dir, name string) {
	t.Helper()
	for _, role := range []string{"app", "migrator"} {
		raw, err := json.Marshal(cluster.Config("halls_" + role))
		check(t, err)
		write(t, dir+"/"+role+".json", raw)
	}
	adoptiontest.RunGoTest(t, dir, []string{"-mod=readonly", "-tags=integration", "-race", "-count=1", "-run", "^" + name + "$", "."},
		adoptiontest.RequiredTest{Package: "example.org/halls", Test: name})
	t.Logf("copied product passed %s", name)
}

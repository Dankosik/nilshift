//go:build integration

package adoption_test

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
)

var hallViewerFiles = slices.Concat(hallFiles, []string{"00003_viewer.sql"})

var hallViewerChecks = slices.Concat(hallChecks, []string{
	"app.hall_viewer.primary_key", "app.hall_viewer.account_id.required", "app.hall_viewer.app_privileges",
})

func previousHalls(t *testing.T) string {
	t.Helper()
	root := previousProductRoot(t, "halls")
	dir := copyHalls(t, root)
	check(t, os.Remove(dir+"/cmd/migrate/migrations/00003_viewer.sql"))
	check(t, os.Remove(dir+"/viewer_test.go"))
	access := filepath.Join(root, "tests", "adoption", "testdata", "halls-v1", "halls_access.go")
	write(t, dir+"/halls/halls_access.go", read(t, access))
	checkHallPlan(t, dir, hallFiles, hallChecks)
	return dir
}

func TestHallsUpgrade(t *testing.T) {
	previous, current := previousHalls(t), copyHalls(t, "../..")
	checkHallPlan(t, current, hallViewerFiles, hallViewerChecks)
	cluster := postgrestest.StartCluster(t, previous, nil)
	db := cluster.Provision(t, previous)
	runHallTest(t, cluster, previous, "TestEditor")
	write(t, current+"/decision.json", read(t, previous+"/decision.json"))
	control := db.MigratorConn(t)
	saved := hallSnapshot(t, control)
	for _, want := range []string{"applied=1", "applied=0"} {
		runHallMigration(t, cluster.Migration(t, current, "halls"), 0, want)
		assertHallHistory(t, control, hallViewerFiles)
		var empty bool
		check(t, control.QueryRow(t.Context(), "SELECT NOT EXISTS (SELECT FROM app.hall_viewer)").Scan(&empty))
		if !empty || hallSnapshot(t, control) != saved {
			t.Fatal("upgrade assigned access or changed existing decisions, grants or migration history")
		}
	}

	grant := hallGrant(t, current)
	tag, err := control.Exec(t.Context(), `WITH removed AS (
		DELETE FROM app.hall_editor WHERE tenant_id=$1 AND hall_id=$2 AND account_id=$3
		RETURNING tenant_id,hall_id,account_id)
		INSERT INTO app.hall_viewer SELECT tenant_id,hall_id,account_id FROM removed`, grant...)
	check(t, err)
	if tag.RowsAffected() != 1 {
		t.Fatal("expected one editor to become a viewer")
	}
	runHallTest(t, cluster, previous, "TestDenied")
	runHallTest(t, cluster, current, "TestViewer")
	tag, err = control.Exec(t.Context(), `DELETE FROM app.hall_viewer
		WHERE tenant_id=$1 AND hall_id=$2 AND account_id=$3`, grant...)
	check(t, err)
	if tag.RowsAffected() != 1 {
		t.Fatal("expected to remove one viewer grant")
	}
	runHallTest(t, cluster, current, "TestDenied")
}

func hallSnapshot(t *testing.T, control *pgx.Conn) string {
	t.Helper()
	var state string
	check(t, control.QueryRow(t.Context(), `SELECT jsonb_build_array(
		(SELECT jsonb_agg(r ORDER BY idempotency_key) FROM app.request_receipt r),
		(SELECT jsonb_agg(h ORDER BY id) FROM app.hall h),
		(SELECT jsonb_agg(e ORDER BY hall_id) FROM app.hall_editor e),
		(SELECT jsonb_agg(m ORDER BY version) FROM migrations.applied_checksums m WHERE version<=2)
	)::text`).Scan(&state))
	return state
}

func assertHallHistory(t *testing.T, control *pgx.Conn, expected []string) {
	t.Helper()
	var files []string
	check(t, control.QueryRow(t.Context(), "SELECT array_agg(filename ORDER BY version) FROM migrations.applied_checksums").Scan(&files))
	if !slices.Equal(files, expected) {
		t.Fatalf("migration ledger = %v, want %v", files, expected)
	}
}

func runHallMigration(t *testing.T, cmd *exec.Cmd, exitCode int, want string) {
	t.Helper()
	out, err := cmd.CombinedOutput()
	if _, exited := errors.AsType[*exec.ExitError](err); err != nil && !exited {
		t.Fatal(err)
	}
	if cmd.ProcessState.ExitCode() != exitCode || strings.TrimSpace(string(out)) != want {
		t.Fatalf("migration returned %v, expected exit %d and %q", err, exitCode, want)
	}
	t.Log(want)
}

func TestHallsMigrationRecovery(t *testing.T) {
	previous, current := previousHalls(t), copyHalls(t, "../..")
	checkHallPlan(t, current, hallViewerFiles, hallViewerChecks)
	cluster := postgrestest.StartCluster(t, previous, nil)
	db := cluster.Provision(t, previous)
	runHallTest(t, cluster, previous, "TestEditor")
	control := db.MigratorConn(t)
	saved := hallSnapshot(t, control)
	cmd := cluster.Migration(t, current, "halls")
	tx, err := control.Begin(t.Context())
	check(t, err)
	defer func() { _ = postgres.Rollback(t.Context(), tx) }()
	_, err = tx.Exec(t.Context(), "LOCK TABLE app.hall IN ROW EXCLUSIVE MODE")
	check(t, err)
	runHallMigration(t, cmd, 1, "migration_failed stage=goose version=3 sqlstate=55P03")
	check(t, postgres.Rollback(t.Context(), tx))
	assertHallHistory(t, control, hallFiles)
	var uninstalled bool
	check(t, control.QueryRow(t.Context(), "SELECT to_regclass('app.hall_viewer') IS NULL").Scan(&uninstalled))
	if !uninstalled {
		t.Fatal("blocked migration left the viewer table behind")
	}
	_, err = control.Exec(t.Context(), "GRANT INSERT ON app.hall_editor TO halls_app")
	check(t, err)
	for range 2 {
		runHallMigration(t, cluster.Migration(t, current, "halls"), 1,
			`migration_postconditions check=app.hall_editor.app_privileges cause="expected true"`)
		assertHallHistory(t, control, hallViewerFiles)
	}
	_, err = control.Exec(t.Context(), "REVOKE INSERT ON app.hall_editor FROM halls_app")
	check(t, err)
	runHallMigration(t, cluster.Migration(t, current, "halls"), 0, "applied=0")
	if hallSnapshot(t, control) != saved {
		t.Fatal("migration recovery changed existing data or history")
	}
}

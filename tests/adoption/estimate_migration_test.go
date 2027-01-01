//go:build integration

package adoption_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/tests/fixtures/probe"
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
	platform := filepath.Join(root, "internal", "platform")
	source := filepath.Join(root, "tests", "adoption", "testdata", "estimates")
	check(t, os.CopyFS(dir+"/internal/platform", os.DirFS(platform)))
	check(t, os.CopyFS(dir, os.DirFS(source)))
	producer := filepath.Join(platform, "jobs", "producer")
	copyOperation(t, dir, producer, "estimates", "approval", "current", "service")
	if version == "v1" || version == "v2" {
		for _, path := range []string{
			"deploy/history.sql", "cmd/migrate/migrations/00006_history_access.sql", "estimates/history_test.go",
			"estimatehttp/history.go", "estimatehttp/internal/history", "cmd/host/history_test.go",
		} {
			check(t, os.RemoveAll(dir+"/"+path))
		}
	}
	switch version {
	case "previous":
		copyOperation(t, dir, producer, "estimates", "checks")
	case "v1":
		for _, path := range []string{
			"cmd/migrate/main.go", "cmd/migrate/management.go", "estimatehttp/management.go", "estimatehttp/internal/manage",
			"estimates/management_test.go",
		} {
			check(t, os.RemoveAll(dir+"/"+path))
		}
		check(t, os.CopyFS(dir, os.DirFS(source+"-v1")))
	case "v2", "archived-v2":
		if version == "v2" {
			check(t, os.Remove(dir+"/cmd/migrate/main.go"))
			check(t, os.CopyFS(dir, os.DirFS(source+"-v2")))
		}
		copyOperation(t, dir, producer, "estimates", "checks", "management")
	case "v3":
		copyEstimateGenerator(t, root, source, dir)
		bootstrap := read(t, dir+"/deploy/postgres.sql")
		write(t, dir+"/deploy/postgres.sql", append(bootstrap, read(t, dir+"/deploy/history.sql")...))
		copyOperation(t, dir, producer, "estimates", "checks", "management", "history_checks", "history")
	default:
		t.Fatal("unknown estimates release")
	}
	return dir
}

func copyEstimateGenerator(t *testing.T, root, source, dir string) {
	t.Helper()
	const template = "dev/generate/bearer.tmpl"
	for _, file := range []string{"dev/generate/main.go", template, "dev/generate/bearer.yaml"} {
		write(t, filepath.Join(dir, file), read(t, filepath.Join(root, file)))
	}
	for _, profile := range estimateHTTPProfiles {
		api := filepath.Join(profile, "api")
		from, err := filepath.Rel(filepath.Join(source, api), filepath.Join(root, template))
		check(t, err)
		to, err := filepath.Rel(filepath.Join(dir, api), filepath.Join(dir, template))
		check(t, err)
		config := filepath.Join(dir, api, "oapi-codegen.yaml")
		updated := strings.ReplaceAll(string(read(t, config)), filepath.ToSlash(from), filepath.ToSlash(to))
		write(t, config, []byte(updated))
	}
}

func startEstimates(t *testing.T, dir string) (*postgrestest.Cluster, *postgrestest.Database) {
	t.Helper()
	cluster := postgrestest.StartCluster(t, dir, nil)
	db := cluster.Provision(t, dir)
	return cluster, db
}

var estimateMigrations = []string{
	"00001_river.sql", "00002_enqueue_app.sql", "00003_estimates.sql", "00004_management.sql", "00005_receipts.sql",
}

var estimateHistoryMigrations = append(slices.Clone(estimateMigrations), "00006_history_access.sql")

func expectEstimateMigration(t *testing.T, cmd *exec.Cmd, want string) {
	t.Helper()
	out, err := cmd.CombinedOutput()
	got := strings.TrimSpace(string(out))
	assertLogsRedacted(t, got, probe.Marker)
	if got != want || (err == nil) != strings.HasPrefix(want, "applied=") {
		t.Fatalf("migration returned %q (%v), want %q", got, err, want)
	}
	t.Log(got)
}

func checkEstimateLedger(t *testing.T, conn *pgx.Conn, files []string) {
	t.Helper()
	var got []string
	check(t, conn.QueryRow(t.Context(), `SELECT array_agg(filename ORDER BY version)
		FROM migrations.applied_checksums`).Scan(&got))
	if !slices.Equal(got, files) {
		t.Fatalf("applied migrations %v, want %v", got, files)
	}
}

func estimateHistory(t *testing.T, conn *pgx.Conn) string {
	t.Helper()
	var state string
	check(t, conn.QueryRow(t.Context(), `SELECT jsonb_build_array(
		(SELECT jsonb_agg(e ORDER BY tenant_id,id) FROM app.estimates e),
		(SELECT jsonb_agg(to_jsonb(a) - 'can_manage' ORDER BY tenant_id,estimate_id,employee_id) FROM app.estimate_access a),
		(SELECT jsonb_agg(h ORDER BY number) FROM app.estimate_approvals h),
		(SELECT jsonb_agg(j ORDER BY id) FROM app.river_job j))::text`).Scan(&state))
	return state
}

func verifyEstimateUpgrade(t *testing.T, conn *pgx.Conn, before string) {
	t.Helper()
	checkEstimateLedger(t, conn, estimateMigrations)
	var empty bool
	check(t, conn.QueryRow(t.Context(), `SELECT NOT EXISTS (SELECT FROM app.estimate_access WHERE can_manage)
		AND NOT EXISTS (SELECT FROM app.request_receipt)`).Scan(&empty))
	if !empty || estimateHistory(t, conn) != before {
		t.Fatal("upgrade granted access, created receipts or changed estimates, approvals or pending work")
	}
}

func upgradeEstimates(t *testing.T, cluster *postgrestest.Cluster, db *postgrestest.Database, dir string) {
	t.Helper()
	conn := db.MigratorConn(t)
	checkEstimateLedger(t, conn, estimateMigrations[:3])
	before := estimateHistory(t, conn)
	for _, want := range []string{"applied=2", "applied=0"} {
		expectEstimateMigration(t, cluster.Migration(t, dir, "estimates"), want)
		verifyEstimateUpgrade(t, conn, before)
	}
}

func TestEstimateMigration(t *testing.T) {
	t.Run("v2 to v3", checkEstimateHistoryUpgrade)
	previous := copyEstimatesFrom(t, previousProductRoot(t, "estimates"), "v1")
	cluster, db := startEstimates(t, previous)
	current := copyEstimates(t, "v2")
	blocked := cluster.Migration(t, current, "estimates")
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
	check(t, pgx.BeginFunc(ctx, app, func(tx pgx.Tx) error {
		var allowed bool
		check(t, tx.QueryRow(ctx, `SELECT can_approve FROM app.estimates e
			JOIN app.estimate_access a ON (e.tenant_id,e.id)=(a.tenant_id,a.estimate_id)
			FOR SHARE OF e, a`).Scan(&allowed))
		if !allowed {
			t.Fatal("missing initial approval permission")
		}
		expectEstimateMigration(t, blocked, "migration_failed stage=goose version=4 sqlstate=55P03")
		return nil
	}))
	checkEstimateLedger(t, admin, estimateMigrations[:3])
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
	before := estimateHistory(t, admin)
	_, err = admin.Exec(ctx, "GRANT UPDATE (can_approve) ON app.estimate_access TO estimates_app")
	check(t, err)
	for range 2 {
		expectEstimateMigration(t, cluster.Migration(t, current, "estimates"),
			`migration_postconditions check=management_permissions cause="expected true"`)
		verifyEstimateUpgrade(t, admin, before)
	}
	_, err = admin.Exec(ctx, "REVOKE UPDATE (can_approve) ON app.estimate_access FROM estimates_app")
	check(t, err)
	expectEstimateMigration(t, cluster.Migration(t, current, "estimates"), "applied=0")
	verifyEstimateUpgrade(t, admin, before)
}

func archivedManagedEstimates(t *testing.T) string {
	t.Helper()
	const revision = "3e54809c601ffeb93f860e569c16503e647262c5"
	dir := t.TempDir()
	archive := filepath.Join(dir, "source.tar")
	run(t, "../..", "git", "archive", "--output="+archive, revision)
	run(t, dir, "tar", "-xf", archive)
	t.Logf("estimates V2 writer and migrator %s", revision)
	return copyEstimatesFrom(t, dir, "archived-v2")
}

func checkEstimateHistoryUpgrade(t *testing.T) {
	t.Helper()
	previous := archivedManagedEstimates(t)
	current := copyEstimates(t, "v3")
	binary := buildEstimateHost(t, previous, "api")
	cluster, db := startEstimates(t, previous)
	control := db.MigratorConn(t)
	checkEstimateLedger(t, control, estimateMigrations)
	seedEstimate(t, cluster, estimateID)
	old := startEstimateHost(t, binary, cluster)
	until := time.Now().Add(24 * time.Hour)
	first := estimateRequest(t, old.base, "employee", "/approvals", estimateKey, estimateReview, 201, "false")
	pending := approvalSnapshot(t, control, estimateID, estimateKey, first, 1)
	_, err := control.Exec(t.Context(), "UPDATE app.estimate_access SET can_manage=true WHERE employee_id=$1", estimateManager)
	check(t, err)
	const revision = `{"estimate_id":"` + estimateID + `","revision":3,"amount_minor":61000}`
	key := uuid.NewV7().String()
	estimateRequest(t, old.base, "manager", "/revisions", key, revision, 201, "false")
	snapshot := func() string {
		t.Helper()
		var data string
		check(t, control.QueryRow(t.Context(), `SELECT jsonb_build_array(
			(SELECT jsonb_agg(c ORDER BY version) FROM migrations.applied_checksums c WHERE version <= 5),
			(SELECT jsonb_agg(a ORDER BY employee_id) FROM app.estimate_access a),
			(SELECT jsonb_agg(r ORDER BY idempotency_key) FROM app.request_receipt r))::text`).Scan(&data))
		return data + estimateHistory(t, control)
	}
	before := snapshot()
	postgrestest.PSQL(t, cluster.Container, "estimates", string(read(t, current+"/deploy/history.sql")))
	for _, want := range []string{"applied=1", "applied=0"} {
		expectEstimateMigration(t, cluster.Migration(t, current, "estimates"), want)
		checkEstimateLedger(t, control, estimateHistoryMigrations)
		var grants int
		check(t, control.QueryRow(t.Context(), "SELECT count(*) FROM app.estimate_history_access").Scan(&grants))
		if grants != 0 || snapshot() != before {
			t.Fatal("V3 granted history access or changed V2 data or checksums")
		}
		checkEstimateReady(t, old.base, 200)
		replayEstimate(t, old.base, estimateKey, estimateReview, first, until)
		estimateRequest(t, old.base, "manager", "/revisions", key, revision, 201, "true")
		if approvalSnapshot(t, control, estimateID, estimateKey, first, 1) != pending {
			t.Fatal("V2 recovery on the expanded schema replaced the approval or pending notice")
		}
	}
	old.stop(t)
	old = startEstimateHost(t, binary, cluster)
	id := uuid.NewV7().String()
	seedEstimate(t, cluster, id)
	key = uuid.NewV7().String()
	review := `{"estimate_id":"` + id + `","revision":3}`
	issued := estimateRequest(t, old.base, "employee", "/approvals", key, review, 201, "false")
	next := approvalSnapshot(t, control, id, key, issued, 2)
	t.Logf("V2 retained approval=%d job=%d and wrote approval=%d job=%d after V3", pending.number, pending.job, next.number, next.job)
	old.stop(t)
}

func TestEstimateSchemaDrift(t *testing.T) {
	for _, version := range []string{"v1", "v2", "v3"} {
		t.Run(version, func(t *testing.T) {
			dir := copyEstimates(t, version)
			api := buildEstimateHost(t, dir, "api")
			cluster, db := startEstimates(t, dir)
			seedEstimate(t, cluster, estimateID)
			server := startEstimateHost(t, api, cluster)
			checkEstimateReady(t, server.base, 200)
			admin := db.MigratorConn(t)
			type driftCase struct {
				name, change, repair, failedCheck string
				status                            int
			}
			drifts := []driftCase{
				{
					name: "amount", failedCheck: "app.estimate_approvals.amount_minor.required", status: 503,
					change: "RENAME COLUMN amount_minor TO saved_amount_minor",
					repair: "RENAME COLUMN saved_amount_minor TO amount_minor",
				},
				{
					name: "timestamp", failedCheck: "approval_history", status: 500,
					change: "ALTER COLUMN approved_at DROP DEFAULT",
					repair: "ALTER COLUMN approved_at SET DEFAULT clock_timestamp()",
				},
				{
					name: "number", failedCheck: "approval_history", status: 500,
					change: "ALTER COLUMN number DROP IDENTITY",
					repair: "ALTER COLUMN number ADD GENERATED ALWAYS AS IDENTITY",
				},
			}
			if version == "v3" {
				drifts = append(drifts,
					driftCase{"required", "ADD COLUMN department text NOT NULL", "DROP COLUMN department", "app.estimate_approvals.insert_columns", 500},
					driftCase{"generated", "ALTER COLUMN amount_minor ADD GENERATED ALWAYS AS IDENTITY", "ALTER COLUMN amount_minor DROP IDENTITY", "app.estimate_approvals.insert_columns", 500},
				)
			}
			for _, drift := range drifts {
				t.Run(drift.name, func(t *testing.T) {
					const alter = "ALTER TABLE app.estimate_approvals "
					_, err := admin.Exec(t.Context(), alter+drift.change)
					check(t, err)
					t.Run("readiness", func(t *testing.T) {
						checkEstimateReady(t, server.base, 503)
					})
					t.Run("approval", func(t *testing.T) {
						estimateRequest(t, server.base, "employee", "/approvals", estimateKey, estimateReview, drift.status, "")
					})
					t.Run("migrator", func(t *testing.T) {
						expectEstimateMigration(t, cluster.Migration(t, dir, "estimates"),
							`migration_postconditions check=`+drift.failedCheck+` cause="expected true"`)
					})
					t.Run("startup", func(t *testing.T) {
						checkColdEstimateHost(t, api, cluster)
					})
					_, err = admin.Exec(t.Context(), alter+drift.repair)
					check(t, err)
					expectEstimateMigration(t, cluster.Migration(t, dir, "estimates"), "applied=0")
					checkEstimateReady(t, server.base, 200)
				})
			}
			if version == "v3" {
				_, err := admin.Exec(t.Context(), "ALTER TABLE app.estimate_history_access RENAME COLUMN employee_id TO removed_id")
				check(t, err)
				checkEstimateReady(t, server.base, 503)
				checkColdEstimateHost(t, api, cluster)
				expectEstimateMigration(t, cluster.Migration(t, dir, "estimates"),
					`migration_postconditions check=app.estimate_history_access.primary_key cause="expected true"`)
				_, err = admin.Exec(t.Context(), "ALTER TABLE app.estimate_history_access RENAME COLUMN removed_id TO employee_id")
				check(t, err)
				expectEstimateMigration(t, cluster.Migration(t, dir, "estimates"), "applied=0")
				checkEstimateReady(t, server.base, 200)
				_, err = admin.Exec(t.Context(), "GRANT INSERT (tenant_id) ON app.estimate_history_access TO estimates_app")
				check(t, err)
				checkEstimateReady(t, server.base, 503)
				checkColdEstimateHost(t, api, cluster)
				expectEstimateMigration(t, cluster.Migration(t, dir, "estimates"),
					`migration_postconditions check=history_permissions cause="expected true"`)
				_, err = admin.Exec(t.Context(), "REVOKE INSERT (tenant_id) ON app.estimate_history_access FROM estimates_app")
				check(t, err)
				expectEstimateMigration(t, cluster.Migration(t, dir, "estimates"), "applied=0")
				checkEstimateReady(t, server.base, 200)
				for _, options := range []string{"INHERIT FALSE, SET TRUE", "INHERIT TRUE, SET FALSE"} {
					postgrestest.PSQL(t, cluster.Container, "estimates", "GRANT estimates_history_admin TO estimates_app WITH "+options)
					checkEstimateReady(t, server.base, 503)
					checkColdEstimateHost(t, api, cluster)
					expectEstimateMigration(t, cluster.Migration(t, dir, "estimates"),
						`migration_postconditions check=runtime_roles cause="expected true"`)
					postgrestest.PSQL(t, cluster.Container, "estimates", "REVOKE estimates_history_admin FROM estimates_app")
					expectEstimateMigration(t, cluster.Migration(t, dir, "estimates"), "applied=0")
					checkEstimateReady(t, server.base, 200)
				}
			}
			estimateRequest(t, server.base, "employee", "/approvals", estimateKey, estimateReview, 201, "false")
			server.stop(t)
		})
	}
}

func TestEstimateMigrationFresh(t *testing.T) {
	cluster, db := startEstimates(t, copyEstimates(t, "v3"))
	admin := db.MigratorConn(t)
	checkEstimateLedger(t, admin, estimateHistoryMigrations)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	manager := uuid.NewV7().String()
	_, err := admin.Exec(ctx, `WITH created AS (
		INSERT INTO app.estimates (tenant_id, id, revision, amount_minor)
			VALUES (uuidv7(), uuidv7(), 1, 1500) RETURNING tenant_id,id)
		INSERT INTO app.estimate_access (tenant_id, estimate_id, employee_id, can_approve)
			SELECT tenant_id,id,employee_id,allowed FROM created
			CROSS JOIN (VALUES ($1::uuid, false), (uuidv7(), true)) AS employees(employee_id,allowed)`, manager)
	check(t, err)
	_, err = admin.Exec(ctx, "UPDATE app.estimate_access SET can_manage=true WHERE employee_id=$1", manager)
	check(t, err)
	app, err := postgres.NewPool(ctx, "estimates", db.App)
	check(t, err)
	defer app.Close()
	_, err = app.Exec(ctx, "UPDATE app.estimate_access SET can_manage=true")
	if !postgres.IsInsufficientPrivilege(err) {
		t.Fatalf("app assigning management rights: %v", err)
	}
	var assigned bool
	check(t, app.QueryRow(ctx, `SELECT count(*)=2 AND bool_and(can_manage=(employee_id=$1))
		FROM app.estimate_access`, manager).Scan(&assigned))
	if !assigned {
		t.Fatal("management rights must belong only to the selected employee")
	}
	_, err = app.Exec(ctx, "UPDATE app.estimates SET amount_minor=0")
	if pg, ok := errors.AsType[*pgconn.PgError](err); !ok || pg.Code != pgerrcode.CheckViolation {
		t.Fatalf("changing the amount without a revision: %v", err)
	}
	tag, err := app.Exec(ctx, `UPDATE app.estimates SET revision=2, amount_minor=0
		WHERE revision=1 AND amount_minor=1500`)
	check(t, err)
	if tag.RowsAffected() != 1 {
		t.Fatal("expected the original amount to remain until revision 2")
	}
	worker, err := postgres.NewWorkerPool(ctx, "estimates", db.Worker)
	check(t, err)
	defer worker.Close()
	_, err = worker.Exec(ctx, "SELECT id FROM app.river_job LIMIT 0")
	check(t, err)
	for _, query := range []string{
		"SELECT amount_minor FROM app.estimates",
		"SELECT tenant_id FROM app.estimate_history_access",
		"SELECT number FROM app.estimate_approvals",
		"SELECT can_manage FROM app.estimate_access",
		"SELECT response FROM app.request_receipt",
	} {
		_, err = worker.Exec(ctx, query)
		if !postgres.IsInsufficientPrivilege(err) {
			t.Fatalf("unexpected worker access for %s: %v", query, err)
		}
	}
	verifyEstimateHistoryPermissions(t, cluster, app)
	if got := db.Migrate(t); got != "applied=0" {
		t.Fatalf("reapplying V3 returned %q", got)
	}
}

func verifyEstimateHistoryPermissions(t *testing.T, cluster *postgrestest.Cluster, app *pgxpool.Pool) {
	t.Helper()
	ctx := t.Context()
	const table = "app.estimate_history_access"
	const grant = "INSERT INTO " + table + " (tenant_id,employee_id,estimate_id) SELECT tenant_id, employee_id, estimate_id FROM app.estimate_access"
	count := func(want int) {
		t.Helper()
		var rows int
		check(t, app.QueryRow(ctx, "SELECT count(*) FROM "+table).Scan(&rows))
		if rows != want {
			t.Fatalf("history grants = %d, want %d", rows, want)
		}
	}
	count(0)
	for _, query := range []string{grant, "UPDATE " + table + " SET employee_id=uuidv7()", "SET ROLE estimates_history_admin"} {
		if _, err := app.Exec(ctx, query); !postgres.IsInsufficientPrivilege(err) {
			t.Fatalf("application privilege for %s: %v", query, err)
		}
	}
	const key = " WHERE tenant_id='" + estimateTenant + "' AND employee_id='" + estimateEmployee + "' AND estimate_id='" + estimateID + "'"
	const asOperator = "SET ROLE estimates_history_admin; "
	seedEstimate(t, cluster, estimateID)
	if postgrestest.PSQL(t, cluster.Container, "estimates", asOperator+`
		SELECT current_user = 'estimates_history_admin'
			AND NOT has_any_column_privilege('app.estimate_access', 'SELECT,INSERT,UPDATE')
			AND NOT has_table_privilege('app.estimate_access', 'DELETE')
			AND NOT has_any_column_privilege('app.estimate_approvals', 'SELECT,INSERT,UPDATE')`) != "t" {
		t.Fatal("history operator has access to membership or approvals")
	}
	const issue = "INSERT INTO " + table + " (tenant_id, employee_id, estimate_id) VALUES ('" +
		estimateTenant + "', '" + estimateEmployee + "', '" + estimateID + "')"
	postgrestest.PSQL(t, cluster.Container, "estimates", asOperator+issue)
	count(1)
	postgrestest.PSQL(t, cluster.Container, "estimates", asOperator+"DELETE FROM "+table+key)
	count(0)
	postgrestest.PSQL(t, cluster.Container, "estimates", asOperator+issue)
	_, err := app.Exec(ctx, "DELETE FROM "+table+key)
	check(t, err)
	count(0)
}

func TestEstimateMigrationPlan(t *testing.T) {
	management := []string{"app.estimate_access.can_manage.required", "management_permissions", "receipts"}
	checks := []string{
		"app_indexes", "runtime_roles", "river.app_producer",
		"app.estimates.primary_key", "app.estimate_access.primary_key", "app.estimate_approvals.primary_key",
		"app.estimates.tenant_id.required", "app.estimates.id.required",
		"app.estimates.revision.required", "app.estimates.amount_minor.required",
		"app.estimate_access.tenant_id.required", "app.estimate_access.estimate_id.required",
		"app.estimate_access.employee_id.required", "app.estimate_access.can_approve.required",
		"app.estimate_approvals.number.required", "app.estimate_approvals.tenant_id.required",
		"app.estimate_approvals.employee_id.required", "app.estimate_approvals.request_key.required",
		"app.estimate_approvals.estimate_id.required", "app.estimate_approvals.revision.required",
		"app.estimate_approvals.amount_minor.required", "app.estimate_approvals.approved_at.required",
		"lock_columns",
		"app.estimate_approvals.app_privileges", "approval_history", "app.estimates.app_privileges",
	}
	for _, release := range []struct {
		dir           string
		files, checks []string
	}{
		{copyEstimates(t, "v1"), estimateMigrations[:3], []string{"app.estimate_access.app_privileges"}},
		{copyEstimates(t, "v2"), estimateMigrations, management},
		{"testdata/estimates", estimateHistoryMigrations, slices.Concat(management, []string{
			"app.estimate_approvals.insert_columns", "app.estimate_history_access.primary_key",
			"app.estimate_history_access.tenant_id.required", "app.estimate_history_access.employee_id.required",
			"app.estimate_history_access.estimate_id.required", "app.estimate_history_access.insert_columns", "history_permissions",
		})},
	} {
		var plan migrate.Plan
		check(t, json.Unmarshal([]byte(run(t, release.dir, "go", "run", "./cmd/migrate", "--plan")), &plan))
		if plan.Owner != "estimates" || !plan.River || !slices.Equal(plan.Roles, []string{"app", "worker"}) ||
			!slices.Equal(plan.Files, release.files) || !slices.Equal(plan.Checks, slices.Concat(checks, release.checks)) {
			t.Fatalf("unexpected estimate migration plan %+v", plan)
		}
	}
}

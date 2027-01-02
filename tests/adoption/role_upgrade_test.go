//go:build integration

package adoption_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"io/fs"
	"net/http"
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
	"example.com/backend/tests/fixtures/adoptiontest"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

const roleHandoffModule = "example.org/rolehandoff"

var roleHandoffV1Files = []string{
	"00001_receipts.sql",
	"00002_river.sql",
	"00003_enqueue_app.sql",
	"00004_permits.sql",
}

var roleHandoffV2Files = slices.Concat(roleHandoffV1Files, []string{
	"00005_expand_permits.sql",
})

var roleHandoffV1Checks = []string{
	"app_indexes",
	"runtime_roles",
	"river.app_producer",
	"receipts",
	"app.permit_issuer.primary_key",
	"app.permit_issuer.tenant_id.required",
	"app.permit_issuer.account_id.required",
	"app.permit_issuer.app_privileges",
	"app.permit.primary_key",
	"app.permit.code.required",
	"app.permit.accepted_at.required",
	"app.permit.insert_columns",
	"app.permit.app_privileges",
	"app.permit_fulfillment.primary_key",
	"app.permit_fulfillment.code.required",
	"app.permit_fulfillment.status.required",
	"app.permit_fulfillment.insert_columns",
	"app.permit_fulfillment.worker_privileges",
	"permit_board.view",
}

var roleHandoffV2Checks = []string{
	"app_indexes",
	"runtime_roles",
	"river.app_producer",
	"receipts",
	"app.permit_issuer.primary_key",
	"app.permit_issuer.tenant_id.required",
	"app.permit_issuer.account_id.required",
	"app.permit_issuer.app_privileges",
	"app.permit_viewer.primary_key",
	"app.permit_viewer.tenant_id.required",
	"app.permit_viewer.account_id.required",
	"app.permit_viewer.app_privileges",
	"app.permit.primary_key",
	"app.permit.code.required",
	"app.permit.accepted_at.required",
	"app.permit.insert_columns",
	"app.permit.app_privileges",
	"app.permit_fulfillment.primary_key",
	"app.permit_fulfillment.code.required",
	"app.permit_fulfillment.status.required",
	"app.permit_fulfillment.insert_columns",
	"app.permit_fulfillment.worker_privileges",
	"permit.v2_columns",
	"permit_board.view",
}

type roleHandoffRecord struct {
	Actor struct {
		TenantID  string `json:"tenant_id"`
		AccountID string `json:"account_id"`
	} `json:"actor"`
	Key   string `json:"key"`
	Input struct {
		Code string `json:"code"`
	} `json:"input"`
	Decision struct {
		PermitID string `json:"permit_id"`
	} `json:"decision,omitzero"`
}

func TestRoleProvisionedUpgrade(t *testing.T) {
	bin := t.TempDir()
	dirV1 := prepareRoleHandoffV1(t, bin)
	assertRoleHandoffPlan(t, dirV1, filepath.Join(bin, "migrate-v1"), roleHandoffV1Files, roleHandoffV1Checks)

	cluster := pgtest.StartFrom(t, dirV1)
	cluster.Prepare(t, "handoff", "app,worker")

	runRoleMigration(t, filepath.Join(bin, "migrate-v1"), cluster.Config("handoff_migrator"), 0, "applied=4")
	runRoleMigration(t, filepath.Join(bin, "migrate-v1"), cluster.Config("handoff_migrator"), 0, "applied=0")

	migrator := openRoleMigrator(t, cluster)
	assertRoleMigrationHistory(t, migrator, roleHandoffV1Files)
	assertRoleMigrationPostconditions(t, filepath.Join(bin, "migrate-v1"), cluster.Config("handoff_migrator"), migrator, []struct {
		grant, revoke, want string
	}{
		{
			grant:  "GRANT INSERT ON app.permit_issuer TO handoff_app",
			revoke: "REVOKE INSERT ON app.permit_issuer FROM handoff_app",
			want:   `migration_postconditions check=app.permit_issuer.app_privileges cause="expected true"`,
		},
		{
			grant:  "GRANT DELETE ON app.request_receipt TO handoff_app",
			revoke: "REVOKE DELETE ON app.request_receipt FROM handoff_app",
			want:   `migration_postconditions check=receipts cause="expected true"`,
		},
		{
			grant:  "GRANT DELETE ON app.river_job TO handoff_app",
			revoke: "REVOKE DELETE ON app.river_job FROM handoff_app",
			want:   `migration_postconditions check=river.app_producer cause="expected true"`,
		},
	})

	cluster.ProvisionReader(t, "handoff", "permit_board")
	assertCrossRolePoolsRejected(t, cluster)

	appPool, workerPool, readerPool := openRoleRuntimePools(t, cluster)
	assertTLS13Session(t, appPool, "handoff_app")
	assertTLS13Session(t, workerPool, "handoff_worker")
	assertTLS13Session(t, readerPool, "handoff_reader")
	check(t, postgres.CheckReaderAccess(t.Context(), readerPool, "permit_board"))

	assertV1LeastPrivilege(t, appPool, workerPool, readerPool)

	readerV1Addr, readerV1 := startRoleReader(t, dirV1, bin, "reader-v1", cluster.Config("handoff_reader"))
	assertReaderExcessGrantDetected(t, migrator, readerPool, readerV1Addr)

	seed := roleHandoffRecord{Key: uuid.NewV7().String()}
	seed.Actor.TenantID = uuid.NewV7().String()
	seed.Actor.AccountID = uuid.NewV7().String()
	seed.Input.Code = "ALPHA-01"
	_, err := migrator.Exec(t.Context(),
		"INSERT INTO app.permit_issuer (tenant_id, account_id) VALUES ($1, $2)",
		seed.Actor.TenantID, seed.Actor.AccountID)
	check(t, err)

	seedRaw, err := json.Marshal(seed)
	check(t, err)
	write(t, filepath.Join(dirV1, "seed.json"), seedRaw)
	writeRoleConfigs(t, cluster, "handoff", dirV1, "app", "migrator")
	adoptiontest.RunGoTest(t, dirV1,
		[]string{"-mod=readonly", "-tags=integration", "-race", "-count=1", "-run", "^TestV1CommitAndLeavePending$", "."},
		adoptiontest.RequiredTest{Package: roleHandoffModule, Test: "TestV1CommitAndLeavePending"})

	var saved roleHandoffRecord
	check(t, json.Unmarshal(read(t, filepath.Join(dirV1, "decision.json")), &saved))
	v1JobID := assertPendingV1Decision(t, migrator, saved)

	v1Board := getRoleReaderPermit(t, readerV1Addr, saved.Actor.TenantID, saved.Decision.PermitID)
	if v1Board.PermitID != saved.Decision.PermitID || v1Board.Code != "ALPHA-01" || v1Board.Status != "pending" || v1Board.ReleaseTag != "" {
		t.Fatalf("unexpected v1 reader projection: %+v", v1Board)
	}
	stopHostProc(t, readerV1, "reader-v1", probe.Marker)

	dirV2 := prepareRoleHandoffV2(t, dirV1, bin)
	assertRoleHandoffPlan(t, dirV2, filepath.Join(bin, "migrate-v2"), roleHandoffV2Files, roleHandoffV2Checks)

	preUpgrade := roleHandoffSnapshot(t, migrator)
	for _, want := range []string{"applied=1", "applied=0"} {
		runRoleMigration(t, filepath.Join(bin, "migrate-v2"), cluster.Config("handoff_migrator"), 0, want)
		assertRoleMigrationHistory(t, migrator, roleHandoffV2Files)
		var viewerEmpty bool
		check(t, migrator.QueryRow(t.Context(), "SELECT NOT EXISTS (SELECT FROM app.permit_viewer)").Scan(&viewerEmpty))
		if !viewerEmpty || roleHandoffSnapshot(t, migrator) != preUpgrade {
			t.Fatalf("%s mutated existing v1 state or migration history", want)
		}
	}
	assertRoleMigrationPostconditions(t, filepath.Join(bin, "migrate-v2"), cluster.Config("handoff_migrator"), migrator, []struct {
		grant, revoke, want string
	}{
		{
			grant:  "GRANT INSERT ON app.permit_viewer TO handoff_app",
			revoke: "REVOKE INSERT ON app.permit_viewer FROM handoff_app",
			want:   `migration_postconditions check=app.permit_viewer.app_privileges cause="expected true"`,
		},
	})

	write(t, filepath.Join(dirV2, "decision.json"), read(t, filepath.Join(dirV1, "decision.json")))
	writeRoleConfigs(t, cluster, "handoff", dirV2, "app", "migrator")
	adoptiontest.RunGoTest(t, dirV2,
		[]string{"-mod=readonly", "-tags=integration", "-race", "-count=1", "-run", "^TestV2ReplayAndAccess$", "."},
		adoptiontest.RequiredTest{Package: roleHandoffModule, Test: "TestV2ReplayAndAccess"})

	assertInsufficientPrivilege(t, workerPool, "handoff_worker post-upgrade permit_viewer",
		"SELECT count(*) FROM app.permit_viewer")
	assertInsufficientPrivilege(t, workerPool, "handoff_worker post-upgrade request_receipt insert",
		`INSERT INTO app.request_receipt
			(tenant_id, principal_id, operation, idempotency_key, comparison_version, intent, response_version, http_status, response)
			VALUES ($1, $2, 'permits.issue', $3, 1, '{}'::jsonb, 1, 201, '{}'::jsonb)`,
		uuid.NewV7().String(), uuid.NewV7().String(), uuid.NewV7().String())

	workerV2 := startAdopted(t, dirV2, bin, "worker-v2", hostProcConfig{forbidden: []string{probe.Marker}}, map[string]any{
		"Postgres": cluster.Config("handoff_worker"),
	})
	pgtest.AwaitSQLWhileRunning(t, migrator, workerV2, 15*time.Second, 25*time.Millisecond, `SELECT EXISTS (
		SELECT FROM app.river_job j
		JOIN app.permit_fulfillment f ON f.tenant_id = $2 AND f.permit_id = $3
		WHERE j.id = $1 AND j.state = 'completed' AND f.status = 'issued' AND f.release_tag = 'v2')`,
		v1JobID, saved.Actor.TenantID, saved.Decision.PermitID)
	stopHostProc(t, workerV2, "worker-v2", probe.Marker)

	var completedOnce bool
	check(t, migrator.QueryRow(t.Context(), `SELECT
		(SELECT count(*) FROM app.request_receipt) = 1
		AND (SELECT count(*) FROM app.permit) = 1
		AND (SELECT count(*) FROM app.river_job) = 1
		AND (SELECT id = $1 AND kind = 'fulfill_permit_v1' AND queue = 'permits' AND state = 'completed' AND attempt = 1 FROM app.river_job)
		AND (SELECT count(*) FROM app.permit_fulfillment) = 1
		AND (SELECT tenant_id = $2 AND permit_id = $3 AND code = $4 AND status = 'issued' AND release_tag = 'v2' FROM app.permit_fulfillment)`,
		v1JobID, saved.Actor.TenantID, saved.Decision.PermitID, saved.Input.Code).Scan(&completedOnce))
	if !completedOnce {
		t.Fatal("v2 worker did not complete the original v1 job exactly once")
	}

	check(t, postgres.CheckReaderAccess(t.Context(), readerPool, "permit_board"))
	readerV2Addr, readerV2 := startRoleReader(t, dirV2, bin, "reader-v2", cluster.Config("handoff_reader"))
	v2Board := getRoleReaderPermit(t, readerV2Addr, saved.Actor.TenantID, saved.Decision.PermitID)
	if v2Board.PermitID != saved.Decision.PermitID || v2Board.Code != "ALPHA-01" || v2Board.Status != "issued" || v2Board.ReleaseTag != "v2" {
		t.Fatalf("unexpected v2 reader projection: %+v", v2Board)
	}
	assertV2ReaderLeastPrivilege(t, readerPool)
	stopHostProc(t, readerV2, "reader-v2", probe.Marker)
}

func prepareRoleHandoffV1(t *testing.T, bin string) string {
	t.Helper()
	root, err := filepath.Abs("../..")
	check(t, err)
	dir := t.TempDir()
	for _, file := range []string{"LICENSE", "go.mod", "go.sum", "deploy/postgres.sql", "deploy/reader.sql", "dev/migrations.sh"} {
		write(t, filepath.Join(dir, file), read(t, filepath.Join(root, file)))
	}
	adoptiontest.CopyTreeSkipTests(t, filepath.Join(root, "internal", "platform"), filepath.Join(dir, "internal", "platform"), map[string]bool{"testdata": true})
	run(t, dir, "bash", "dev/migrations.sh", "add", "cmd/migrate/migrations", "receipts", "jobs-app")
	adoptiontest.CopyTreeSkip(t, "testdata/roleupgrade", dir, map[string]bool{"v2": true})
	rewriteProductModule(t, dir, roleHandoffModule)
	assertNoTemplateReferences(t, dir)
	run(t, dir, "go", "mod", "tidy")
	run(t, dir, "go", "mod", "verify")
	mod := adoptiontest.Product(t, dir)
	if mod.Module.Mod.Path != roleHandoffModule {
		t.Fatalf("v1 product module = %q, want %q", mod.Module.Mod.Path, roleHandoffModule)
	}
	verifyAdoptedCommands(t, dir, bin, []adoptedCommandSpec{
		{
			name:       "migrate-v1",
			pkg:        "./cmd/migrate",
			reqMods:    []string{"github.com/pressly/goose/v3", "github.com/riverqueue/river"},
			forbidMods: []string{"github.com/nats-io/nats.go", "github.com/redis/go-redis/v9", "github.com/resend/resend-go/v4"},
		},
		{
			name:       "reader-v1",
			pkg:        "./cmd/reader",
			reqMods:    []string{"github.com/jackc/pgx/v5"},
			forbidMods: []string{"github.com/pressly/goose/v3", "github.com/riverqueue/river", "github.com/nats-io/nats.go", "github.com/redis/go-redis/v9", "github.com/resend/resend-go/v4"},
			forbidPkgs: []string{roleHandoffModule + "/internal/platform/identity"},
		},
	})
	return dir
}

func prepareRoleHandoffV2(t *testing.T, dirV1, bin string) string {
	t.Helper()
	dirV2 := t.TempDir()
	check(t, os.CopyFS(dirV2, os.DirFS(dirV1)))
	for _, transient := range []string{"handoff_v1_test.go", "seed.json", "decision.json", "app.json", "migrator.json"} {
		err := os.Remove(filepath.Join(dirV2, transient))
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			t.Fatal(err)
		}
	}
	overlayRoot := filepath.Join("testdata", "roleupgrade", "v2")
	check(t, filepath.WalkDir(overlayRoot, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		rel, err := filepath.Rel(overlayRoot, path)
		if err != nil {
			return err
		}
		write(t, filepath.Join(dirV2, rel), read(t, path))
		return nil
	}))
	for _, name := range roleHandoffV1Files {
		oldBytes := read(t, filepath.Join(dirV1, "cmd", "migrate", "migrations", name))
		newBytes := read(t, filepath.Join(dirV2, "cmd", "migrate", "migrations", name))
		if !bytes.Equal(oldBytes, newBytes) {
			t.Fatalf("v2 modified v1 migration file %s", name)
		}
	}
	assertNoTemplateReferences(t, dirV2)
	run(t, dirV2, "go", "mod", "tidy")
	run(t, dirV2, "go", "mod", "verify")
	adoptiontest.Product(t, dirV2)
	verifyAdoptedCommands(t, dirV2, bin, []adoptedCommandSpec{
		{
			name:       "migrate-v2",
			pkg:        "./cmd/migrate",
			reqMods:    []string{"github.com/pressly/goose/v3", "github.com/riverqueue/river"},
			forbidMods: []string{"github.com/nats-io/nats.go", "github.com/redis/go-redis/v9", "github.com/resend/resend-go/v4"},
		},
		{
			name:       "reader-v2",
			pkg:        "./cmd/reader",
			reqMods:    []string{"github.com/jackc/pgx/v5"},
			forbidMods: []string{"github.com/pressly/goose/v3", "github.com/riverqueue/river", "github.com/nats-io/nats.go", "github.com/redis/go-redis/v9", "github.com/resend/resend-go/v4"},
			forbidPkgs: []string{roleHandoffModule + "/internal/platform/identity"},
		},
		{
			name:       "worker-v2",
			pkg:        "./cmd/worker",
			reqMods:    []string{"github.com/riverqueue/river", "github.com/jackc/pgx/v5"},
			forbidMods: []string{"github.com/pressly/goose/v3", "github.com/nats-io/nats.go", "github.com/redis/go-redis/v9", "github.com/resend/resend-go/v4"},
		},
	})
	return dirV2
}

func assertRoleHandoffPlan(t *testing.T, dir, bin string, wantFiles, wantChecks []string) {
	t.Helper()
	raw := strings.TrimSpace(run(t, dir, bin, "--plan"))
	var plan migrate.Plan
	if err := json.Unmarshal([]byte(raw), &plan, json.RejectUnknownMembers(true)); err != nil {
		t.Fatalf("%s --plan invalid JSON %q: %v", bin, raw, err)
	}
	if plan.Owner != "handoff" || !slices.Equal(plan.Roles, []string{"app", "worker"}) || !plan.River ||
		!slices.Equal(plan.Files, wantFiles) || !slices.Equal(plan.Checks, wantChecks) {
		t.Fatalf("%s --plan = %s, want owner=handoff roles=[app worker] river=true files=%v checks=%v",
			bin, raw, wantFiles, wantChecks)
	}
}

func runRoleMigration(t *testing.T, bin string, cfg postgres.Config, wantExit int, wantOut string) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), bin)
	cmd.Env = []string{
		"DATA_ADDRESS=" + cfg.Address,
		"DATA_PASSWORD_FILE=" + cfg.PasswordFile,
		"DATA_CA_FILE=" + cfg.CAFile,
	}
	out, err := cmd.CombinedOutput()
	got := strings.TrimSpace(string(out))
	assertLogsRedacted(t, got, probe.Marker)
	if _, exited := errors.AsType[*exec.ExitError](err); err != nil && !exited {
		t.Fatal(err)
	}
	if cmd.ProcessState.ExitCode() != wantExit || got != wantOut {
		t.Fatalf("%s exited %d with %q, want exit %d and %q", filepath.Base(bin), cmd.ProcessState.ExitCode(), got, wantExit, wantOut)
	}
}

func assertRoleMigrationHistory(t *testing.T, migrator *pgx.Conn, want []string) {
	t.Helper()
	var files []string
	check(t, migrator.QueryRow(t.Context(), "SELECT array_agg(filename ORDER BY version) FROM migrations.applied_checksums").Scan(&files))
	if !slices.Equal(files, want) {
		t.Fatalf("migrations.applied_checksums = %v, want %v", files, want)
	}
}

func assertRoleMigrationPostconditions(t *testing.T, bin string, cfg postgres.Config, migrator *pgx.Conn, cases []struct {
	grant, revoke, want string
},
) {
	t.Helper()
	for _, tc := range cases {
		_, err := migrator.Exec(t.Context(), tc.grant)
		check(t, err)
		runRoleMigration(t, bin, cfg, 1, tc.want)
		_, err = migrator.Exec(t.Context(), tc.revoke)
		check(t, err)
		runRoleMigration(t, bin, cfg, 0, "applied=0")
	}
}

func openRoleMigrator(t *testing.T, cluster *pgtest.Cluster) *pgx.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cfg := cluster.Config("handoff_migrator")
	cfg.MaxConns = 1
	pool, err := postgres.NewMigrationPool(ctx, "handoff", cfg)
	check(t, err)
	t.Cleanup(pool.Close)
	conn, err := pool.Acquire(ctx)
	check(t, err)
	t.Cleanup(conn.Release)
	return conn.Conn()
}

func openRoleRuntimePools(t *testing.T, cluster *pgtest.Cluster) (appPool, workerPool, readerPool *pgxpool.Pool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	appPool, err := postgres.NewPool(ctx, "handoff", cluster.Config("handoff_app"))
	check(t, err)
	t.Cleanup(appPool.Close)
	workerPool, err = postgres.NewWorkerPool(ctx, "handoff", cluster.Config("handoff_worker"))
	check(t, err)
	t.Cleanup(workerPool.Close)
	readerPool, err = postgres.NewReaderPool(ctx, "handoff", cluster.Config("handoff_reader"))
	check(t, err)
	t.Cleanup(readerPool.Close)
	return appPool, workerPool, readerPool
}

func assertCrossRolePoolsRejected(t *testing.T, cluster *pgtest.Cluster) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	cases := []struct {
		name string
		open func() (*pgxpool.Pool, error)
	}{
		{"app_with_migrator", func() (*pgxpool.Pool, error) {
			return postgres.NewPool(ctx, "handoff", cluster.Config("handoff_migrator"))
		}},
		{"worker_with_migrator", func() (*pgxpool.Pool, error) {
			return postgres.NewWorkerPool(ctx, "handoff", cluster.Config("handoff_migrator"))
		}},
		{"reader_with_migrator", func() (*pgxpool.Pool, error) {
			return postgres.NewReaderPool(ctx, "handoff", cluster.Config("handoff_migrator"))
		}},
		{"app_with_worker", func() (*pgxpool.Pool, error) {
			return postgres.NewPool(ctx, "handoff", cluster.Config("handoff_worker"))
		}},
		{"reader_with_app", func() (*pgxpool.Pool, error) {
			return postgres.NewReaderPool(ctx, "handoff", cluster.Config("handoff_app"))
		}},
	}
	for _, tc := range cases {
		pool, err := tc.open()
		if pool != nil {
			pool.Close()
		}
		if !errors.Is(err, postgres.ErrConfig) {
			t.Fatalf("%s returned %v, want %v", tc.name, err, postgres.ErrConfig)
		}
	}
}

func assertTLS13Session(t *testing.T, pool *pgxpool.Pool, role string) {
	t.Helper()
	var tls13 bool
	check(t, pool.QueryRow(t.Context(),
		"SELECT ssl AND version = 'TLSv1.3' FROM pg_stat_ssl WHERE pid = pg_backend_pid()").Scan(&tls13))
	if !tls13 {
		t.Fatalf("%s connection did not negotiate TLS 1.3", role)
	}
}

func assertInsufficientPrivilege(t *testing.T, pool *pgxpool.Pool, label, sql string, args ...any) {
	t.Helper()
	_, err := pool.Exec(t.Context(), sql, args...)
	if !postgres.IsInsufficientPrivilege(err) {
		t.Fatalf("%s succeeded or returned unexpected error: %v", label, err)
	}
}

func assertV1LeastPrivilege(t *testing.T, appPool, workerPool, readerPool *pgxpool.Pool) {
	t.Helper()
	idA, idB, idC := uuid.NewV7().String(), uuid.NewV7().String(), uuid.NewV7().String()

	assertInsufficientPrivilege(t, appPool, "handoff_app DDL", "CREATE TABLE app.unauthorized_app_ddl (id integer)")
	assertInsufficientPrivilege(t, appPool, "handoff_app migrations.goose_db_version", "SELECT count(*) FROM migrations.goose_db_version")
	assertInsufficientPrivilege(t, appPool, "handoff_app migrations.applied_checksums", "SELECT count(*) FROM migrations.applied_checksums")
	assertInsufficientPrivilege(t, appPool, "handoff_app river_job DELETE", "DELETE FROM app.river_job")
	assertInsufficientPrivilege(t, appPool, "handoff_app river_queue SELECT", "SELECT count(*) FROM app.river_queue")
	assertInsufficientPrivilege(t, appPool, "handoff_app river_leader SELECT", "SELECT count(*) FROM app.river_leader")
	assertInsufficientPrivilege(t, appPool, "handoff_app river_job worker UPDATE", "UPDATE app.river_job SET state = 'completed'")
	assertInsufficientPrivilege(t, appPool, "handoff_app permit_issuer INSERT", "INSERT INTO app.permit_issuer (tenant_id, account_id) VALUES ($1, $2)", idA, idB)
	assertInsufficientPrivilege(t, appPool, "handoff_app permit_fulfillment SELECT", "SELECT count(*) FROM app.permit_fulfillment")

	assertInsufficientPrivilege(t, workerPool, "handoff_worker DDL", "CREATE TABLE app.unauthorized_worker_ddl (id integer)")
	assertInsufficientPrivilege(t, workerPool, "handoff_worker migrations.goose_db_version", "SELECT count(*) FROM migrations.goose_db_version")
	assertInsufficientPrivilege(t, workerPool, "handoff_worker request_receipt INSERT",
		`INSERT INTO app.request_receipt
			(tenant_id, principal_id, operation, idempotency_key, comparison_version, intent, response_version, http_status, response)
			VALUES ($1, $2, 'permits.issue', $3, 1, '{}'::jsonb, 1, 201, '{}'::jsonb)`,
		idA, idB, idC)
	assertInsufficientPrivilege(t, workerPool, "handoff_worker request_receipt SELECT", "SELECT count(*) FROM app.request_receipt")
	assertInsufficientPrivilege(t, workerPool, "handoff_worker river_job DELETE", "DELETE FROM app.river_job")
	assertInsufficientPrivilege(t, workerPool, "handoff_worker permit SELECT", "SELECT count(*) FROM app.permit")
	assertInsufficientPrivilege(t, workerPool, "handoff_worker permit_issuer INSERT", "INSERT INTO app.permit_issuer (tenant_id, account_id) VALUES ($1, $2)", idA, idB)

	assertInsufficientPrivilege(t, readerPool, "handoff_reader DDL", "CREATE TABLE app.unauthorized_reader_ddl (id integer)")
	assertInsufficientPrivilege(t, readerPool, "handoff_reader migrations.goose_db_version", "SELECT count(*) FROM migrations.goose_db_version")
	assertInsufficientPrivilege(t, readerPool, "handoff_reader permit SELECT", "SELECT count(*) FROM app.permit")
	assertInsufficientPrivilege(t, readerPool, "handoff_reader permit_issuer SELECT", "SELECT count(*) FROM app.permit_issuer")
	assertInsufficientPrivilege(t, readerPool, "handoff_reader permit_fulfillment SELECT", "SELECT count(*) FROM app.permit_fulfillment")
	assertInsufficientPrivilege(t, readerPool, "handoff_reader request_receipt SELECT", "SELECT count(*) FROM app.request_receipt")
	assertInsufficientPrivilege(t, readerPool, "handoff_reader river_job SELECT", "SELECT count(*) FROM app.river_job")
	assertInsufficientPrivilege(t, readerPool, "handoff_reader permit INSERT",
		"INSERT INTO app.permit (tenant_id, id, author_id, request_key, code, accepted_at) VALUES ($1, $2, $3, $4, 'BAD', now())",
		idA, idB, idC, uuid.NewV7().String())
	assertViewInsertRejected(t, readerPool,
		"INSERT INTO app.permit_board (tenant_id, permit_id, code, status) VALUES ($1, $2, 'BAD', 'pending')", idA, idB)
}

func assertViewInsertRejected(t *testing.T, readerPool *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	var canInsert bool
	check(t, readerPool.QueryRow(t.Context(), "SELECT has_table_privilege('app.permit_board', 'INSERT')").Scan(&canInsert))
	if canInsert {
		t.Fatal("handoff_reader unexpectedly holds INSERT privilege on app.permit_board")
	}
	_, err := readerPool.Exec(t.Context(), sql, args...)
	pgErr, _ := errors.AsType[*pgconn.PgError](err)
	if pgErr == nil || (pgErr.Code != pgerrcode.InsufficientPrivilege && pgErr.Code != pgerrcode.ObjectNotInPrerequisiteState) {
		t.Fatalf("handoff_reader permit_board INSERT returned unexpected error: %v", err)
	}
}

func assertV2ReaderLeastPrivilege(t *testing.T, readerPool *pgxpool.Pool) {
	t.Helper()
	idA, idB, idC, idD := uuid.NewV7().String(), uuid.NewV7().String(), uuid.NewV7().String(), uuid.NewV7().String()
	assertInsufficientPrivilege(t, readerPool, "handoff_reader v2 permit SELECT", "SELECT count(*) FROM app.permit")
	assertInsufficientPrivilege(t, readerPool, "handoff_reader v2 permit INSERT",
		"INSERT INTO app.permit (tenant_id, id, author_id, request_key, code, accepted_at) VALUES ($1, $2, $3, $4, 'BAD', now())",
		idA, idB, idC, idD)
	assertInsufficientPrivilege(t, readerPool, "handoff_reader v2 permit_issuer SELECT", "SELECT count(*) FROM app.permit_issuer")
	assertInsufficientPrivilege(t, readerPool, "handoff_reader v2 permit_viewer SELECT", "SELECT count(*) FROM app.permit_viewer")
	assertInsufficientPrivilege(t, readerPool, "handoff_reader v2 permit_fulfillment SELECT", "SELECT count(*) FROM app.permit_fulfillment")
	assertInsufficientPrivilege(t, readerPool, "handoff_reader v2 request_receipt SELECT", "SELECT count(*) FROM app.request_receipt")
	assertInsufficientPrivilege(t, readerPool, "handoff_reader v2 river_job SELECT", "SELECT count(*) FROM app.river_job")
	assertInsufficientPrivilege(t, readerPool, "handoff_reader v2 migrations.goose_db_version", "SELECT count(*) FROM migrations.goose_db_version")
	assertViewInsertRejected(t, readerPool,
		"INSERT INTO app.permit_board (tenant_id, permit_id, code, status, release_tag) VALUES ($1, $2, 'BAD', 'pending', 'v2')",
		idA, idB)
}

func startRoleReader(t *testing.T, dir, bin, name string, pg postgres.Config) (string, *probe.Process) {
	t.Helper()
	addr := freeLoopbackAddr(t)
	proc := startAdopted(t, dir, bin, name, hostProcConfig{
		readyURL:  "http://" + addr,
		forbidden: []string{probe.Marker},
	}, map[string]any{
		"Profile":       "local",
		"ListenOn":      addr,
		"TimeoutMillis": 2000,
		"MaxBytes":      4096,
		"MaxConcurrent": 16,
		"Postgres":      pg,
	})
	return addr, proc
}

func assertReaderExcessGrantDetected(t *testing.T, migrator *pgx.Conn, readerPool *pgxpool.Pool, addr string) {
	t.Helper()
	_, err := migrator.Exec(t.Context(), "GRANT SELECT ON app.permit TO handoff_reader")
	check(t, err)
	if err := postgres.CheckReaderAccess(t.Context(), readerPool, "permit_board"); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("CheckReaderAccess with excess base-table grant = %v, want %v", err, postgres.ErrTarget)
	}
	if status := getLocalStatus(t, "http://"+addr+"/readyz"); status != http.StatusServiceUnavailable {
		t.Fatalf("reader /readyz with excess grant = %d, want 503", status)
	}
	_, err = migrator.Exec(t.Context(), "REVOKE SELECT ON app.permit FROM handoff_reader")
	check(t, err)
	check(t, postgres.CheckReaderAccess(t.Context(), readerPool, "permit_board"))
	if status := getLocalStatus(t, "http://"+addr+"/readyz"); status != http.StatusOK {
		t.Fatalf("reader /readyz after revoking excess grant = %d, want 200", status)
	}
}

func getLocalStatus(t *testing.T, url string) int {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, http.NoBody)
	check(t, err)
	res := probe.Send(req, 4096)
	check(t, res.Err)
	return res.Status
}

type roleReaderProjection struct {
	PermitID   string `json:"permit_id"`
	Code       string `json:"code"`
	Status     string `json:"status"`
	ReleaseTag string `json:"release_tag,omitzero"`
}

func getRoleReaderPermit(t *testing.T, addr, tenant, permitID string) roleReaderProjection {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/v1/permits/"+tenant+"/"+permitID, http.NoBody)
	check(t, err)
	res := probe.Send(req, 4096)
	check(t, res.Err)
	if res.Status != http.StatusOK {
		t.Fatalf("GET /v1/permits/%s/%s = %d %s", tenant, permitID, res.Status, res.Body)
	}
	var out roleReaderProjection
	check(t, json.Unmarshal(res.Body, &out, json.RejectUnknownMembers(true)))
	return out
}

func assertPendingV1Decision(t *testing.T, migrator *pgx.Conn, saved roleHandoffRecord) int64 {
	t.Helper()
	var jobID int64
	var ok bool
	check(t, migrator.QueryRow(t.Context(), `SELECT j.id,
		(SELECT count(*) FROM app.request_receipt) = 1
		AND (SELECT count(*) FROM app.permit) = 1
		AND (SELECT count(*) FROM app.river_job) = 1
		AND (SELECT count(*) FROM app.permit_fulfillment) = 0
		AND j.kind = 'fulfill_permit_v1' AND j.queue = 'permits' AND j.state = 'available'
		AND j.args->>'tenant_id' = $1 AND j.args->>'permit_id' = $2 AND j.args->>'code' = $3
		AND r.tenant_id = $1::uuid AND r.principal_id = $4::uuid AND r.idempotency_key = $5::uuid
		AND r.operation = 'permits.issue' AND r.response->>'permit_id' = $2
		FROM app.river_job j CROSS JOIN app.request_receipt r`,
		saved.Actor.TenantID, saved.Decision.PermitID, saved.Input.Code, saved.Actor.AccountID, saved.Key).Scan(&jobID, &ok))
	if !ok || jobID <= 0 {
		t.Fatalf("expected one committed v1 receipt, permit, and pending job; got jobID=%d ok=%v", jobID, ok)
	}
	return jobID
}

func roleHandoffSnapshot(t *testing.T, migrator *pgx.Conn) string {
	t.Helper()
	var state string
	check(t, migrator.QueryRow(t.Context(), `SELECT jsonb_build_array(
		(SELECT jsonb_agg(r ORDER BY idempotency_key) FROM app.request_receipt r),
		(SELECT jsonb_agg(jsonb_build_array(p.tenant_id, p.id, p.author_id, p.request_key, p.code, p.accepted_at) ORDER BY p.id) FROM app.permit p),
		(SELECT jsonb_agg(jsonb_build_array(i.tenant_id, i.account_id) ORDER BY i.account_id) FROM app.permit_issuer i),
		(SELECT jsonb_agg(jsonb_build_array(j.id, j.kind, j.queue, j.state, j.args) ORDER BY j.id) FROM app.river_job j),
		(SELECT jsonb_agg(m ORDER BY version) FROM migrations.applied_checksums m WHERE version <= 4)
	)::text`).Scan(&state))
	return state
}

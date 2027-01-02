//go:build integration

package database_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/jobs/jobsmigrate"
	"example.com/backend/internal/platform/mail/mailmigrate"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

const observeDDL = `CREATE TABLE public.observed(pid integer, command text);
CREATE TABLE public.barrier(needle text);
CREATE FUNCTION public.observe() RETURNS event_trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
BEGIN
 IF session_user = current_database() || '_migrator' THEN
  IF NOT EXISTS (SELECT FROM pg_locks WHERE locktype='advisory' AND pid=pg_backend_pid()
                 AND granted AND classid=0 AND objid=4097083626) THEN
    RAISE EXCEPTION 'executing session has no Goose lock';
  END IF;
  INSERT INTO public.observed VALUES(pg_backend_pid(), current_query());
  IF EXISTS (SELECT FROM public.barrier WHERE strpos(lower(current_query()), needle)>0) THEN
    PERFORM pg_sleep(4);
  END IF;
 END IF;
END; $$;
CREATE EVENT TRIGGER record_ddl ON ddl_command_start EXECUTE FUNCTION public.observe();`

func waitFor(t *testing.T, c *pgx.Conn, statement string) int {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	pending := errors.New("migration barrier not reached")
	pid, err := backoff.Retry(ctx, func() (int, error) {
		var pid int
		if err := c.QueryRow(ctx, statement).Scan(&pid); err != nil {
			return 0, backoff.Permanent(err)
		}
		if pid == 0 {
			return 0, pending
		}
		return pid, nil
	}, backoff.WithBackOff(backoff.NewConstantBackOff(10*time.Millisecond)), backoff.WithMaxElapsedTime(0))
	if err != nil {
		t.Fatalf("migration barrier not reached: %s (%v)", statement, err)
	}
	return pid
}

func read(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	check(t, err)
	return data
}

func sha256Hex(data []byte) string { return fmt.Sprintf("sha256:%x", sha256.Sum256(data)) }

func startMigrationProc(t *testing.T, cmd *exec.Cmd) *probe.Process {
	t.Helper()
	return probe.StartProcess(t, probe.ProcessConfig{
		Dir: cmd.Dir,
		Env: cmd.Env,
	}, cmd.Path, cmd.Args[1:]...)
}

func TestRiverMigration(t *testing.T) {
	c := pgtest.Start(t)
	c.Prepare(t, "orders", "app,worker")
	run := func(t *testing.T) *exec.Cmd { return c.Migration(t, fixture+"/orders", "orders") }
	admin := connect(t, c.AdminDSN("orders"))
	sql(t, admin, observeDDL)
	for _, step := range []struct {
		label, needle string
		version       int
	}{
		{"bootstrap", "create table migrations.applied_checksums", -1},
		{"admitted", "river_migration(", 0},
		{"enum", "river_migration_old", 4},
		{"migration_line", "river_job_state_in_bitmask", 5},
		{"bitmask", "river_notification", 6},
		{"before_goose", "create table app.order_draft", 8},
	} {
		if !t.Run(step.label, func(t *testing.T) {
			sql(t, admin, "INSERT INTO public.barrier VALUES ('"+step.needle+"')")
			defer sqlCleanup(t, admin, "DELETE FROM public.barrier")
			proc := startMigrationProc(t, run(t))
			pid := waitFor(t, admin, `SELECT coalesce(max(pid),0) FROM pg_stat_activity WHERE usename='orders_migrator' AND wait_event='PgSleep'`)
			assert(t, admin, fmt.Sprintf("SELECT count(*)=1 AND bool_and(pid=%d) FROM pg_locks WHERE locktype='advisory' AND granted AND objid=4097083626", pid))
			if step.version == 4 {
				other := startMigrationProc(t, run(t))
				waitFor(t, admin, `SELECT coalesce(max(pid),0) FROM pg_stat_activity WHERE usename='orders_migrator' AND query LIKE '%pg_try_advisory_lock%' AND state='idle'`)
				assert(t, admin, "SELECT count(*)=1 FROM pg_locks WHERE locktype='advisory' AND granted AND objid=4097083626")
				check(t, other.Kill())
				if other.Wait() == nil {
					t.Fatal("competing migration passed protected DDL")
				}
			}
			assert(t, admin, fmt.Sprintf("SELECT pg_terminate_backend(%d, 1000)", pid))
			if proc.Wait() == nil || !strings.Contains(proc.Output(), "migration_session") {
				t.Fatalf("lost backend unexpectedly continued: %s", proc.Output())
			}
			sql(t, admin, "DELETE FROM public.barrier")
			fresh := connect(t, c.AdminDSN("orders"))
			if step.version < 0 {
				assert(t, fresh, "SELECT to_regclass('migrations.goose_db_version') IS NULL AND to_regclass('migrations.applied_checksums') IS NULL")
				return
			}
			assert(t, fresh, "SELECT count(*)=0 FROM migrations.applied_checksums")
			if step.version == 0 {
				assert(t, fresh, "SELECT to_regclass('app.river_migration') IS NULL")
			} else {
				assert(t, fresh, fmt.Sprintf("SELECT array_agg(version ORDER BY version)=ARRAY(SELECT generate_series(1,%d)::bigint) FROM app.river_migration", step.version))
			}
			assert(t, fresh, "SELECT to_regclass('app.order_draft') IS NULL")
		}) {
			return
		}
	}
	migration(t, run(t), "applied=5")
	migration(t, run(t), "applied=0")
	assert(t, admin, "SELECT count(*)=8 AND bool_and(line='main') FROM app.river_migration")
	assert(t, admin, "SELECT array_agg(version ORDER BY version)=ARRAY[1,2,3,4,5]::bigint[] FROM migrations.applied_checksums")
	sql(t, admin, "REVOKE SELECT ON app.request_receipt FROM orders_app")
	migration(t, run(t), `migration_postconditions check=Base.VerifySQL cause="expected true"`)
	sql(t, admin, "GRANT SELECT ON app.request_receipt TO orders_app")
	migration(t, run(t), "applied=0")

	sql(t, admin, "DELETE FROM app.river_migration WHERE version=4")
	out, err := run(t).CombinedOutput()
	if err == nil {
		t.Fatalf("expected failure when River migration version 4 is missing, got %q", out)
	}
	sql(t, admin, "INSERT INTO app.river_migration(line,version) VALUES('main',4)")
	migration(t, run(t), "applied=0")

	t.Run("populated", func(t *testing.T) { populated(t, c) })
}

func TestMigrationAndSchemaContracts(t *testing.T) {
	c := pgtest.Start(t)
	t.Run("checksums_and_postconditions", func(t *testing.T) { testMigrationChecksumsAndPostconditions(t, c) })
	t.Run("empty_goose_version", func(t *testing.T) { testEmptyGooseVersion(t, c) })
	t.Run("interrupted_checksum_commit", func(t *testing.T) { testInterruptedChecksumCommit(t, c) })
	t.Run("lost_session_between_river_and_goose", func(t *testing.T) { testLostSessionBetweenRiverAndGoose(t, c) })
	t.Run("worker_only_river", func(t *testing.T) { testWorkerOnlyRiver(t, c) })
	t.Run("platform_snapshots", func(t *testing.T) { testPlatformSnapshots(t, c) })
	t.Run("local_mail_privileges_upgrade", func(t *testing.T) { testLocalMailPrivilegesUpgrade(t, c) })
	t.Run("lab_receipt_upgrade", func(t *testing.T) { testLabReceiptUpgrade(t, c) })
	t.Run("table_contract", func(t *testing.T) { testTableContract(t, c) })
	t.Run("insert_columns", func(t *testing.T) { testInsertColumns(t, c) })
}

func testMigrationChecksumsAndPostconditions(t *testing.T, c *pgtest.Cluster) {
	c.Prepare(t, "checksums", "app")
	admin := connect(t, c.AdminDSN("checksums"))
	sql(t, admin, observeDDL)

	mig1 := "-- +goose Up\nCREATE TABLE app.initial(id bigint PRIMARY KEY, code text NOT NULL);\nGRANT SELECT ON app.initial TO checksums_app;\n"
	mig2 := "-- +goose Up\nCREATE TABLE app.secondary(id bigint PRIMARY KEY);\nGRANT SELECT ON app.secondary TO checksums_app;\n"
	verify := "SELECT has_table_privilege('checksums_app','app.initial','SELECT') AND has_table_privilege('checksums_app','app.secondary','SELECT');"

	baseFS := func() fstest.MapFS {
		return fstest.MapFS{
			"00001_initial.sql":   &fstest.MapFile{Data: []byte(mig1)},
			"00002_secondary.sql": &fstest.MapFile{Data: []byte(mig2)},
		}
	}
	opts := func(fsys fstest.MapFS) migrate.Options {
		return migrate.Options{
			Owner:  "checksums",
			Roles:  []string{"app"},
			Base:   migrate.Input{FS: fsys, VerifySQL: verify},
			Config: c.Config("checksums_migrator"),
		}
	}

	initial := opts(baseFS()).WithChecks(migrate.Check{Name: "timeouts", SQL: "SELECT current_setting('lock_timeout') = '25ms' AND current_setting('statement_timeout') = '5s'"})
	applied, err := migrate.Run(t.Context(), initial)
	if applied != 2 || err != nil {
		t.Fatalf("initial run: applied=%d err=%v, want applied=2 err=nil", applied, err)
	}
	assert(t, admin, fmt.Sprintf(
		"SELECT count(*)=2 AND bool_and((version=1 AND filename='00001_initial.sql' AND sha256='%s') OR (version=2 AND filename='00002_secondary.sql' AND sha256='%s')) FROM migrations.applied_checksums",
		sha256Hex([]byte(mig1)), sha256Hex([]byte(mig2)),
	))
	assert(t, admin, "SELECT count(DISTINCT pid)=1 FROM public.observed")

	custom := opts(baseFS()).WithChecks(migrate.Check{Name: "timeouts", SQL: "SELECT current_setting('lock_timeout') = '150ms'"})
	custom.Config.LockTimeoutMillis = 150
	applied, err = migrate.Run(t.Context(), custom)
	if applied != 0 || err != nil {
		t.Fatalf("noop run: applied=%d err=%v, want applied=0 err=nil", applied, err)
	}

	sql(t, admin, "REVOKE SELECT ON app.initial FROM checksums_app")
	if _, err := migrate.Run(t.Context(), opts(baseFS())); !errors.Is(err, migrate.ErrPostconditions) || !strings.Contains(err.Error(), "Base.VerifySQL: expected true") {
		t.Errorf("noop verify.sql failure got %v, want failed Base predicate", err)
	}
	sql(t, admin, "GRANT SELECT ON app.initial TO checksums_app")
	if applied, err := migrate.Run(t.Context(), opts(baseFS())); applied != 0 || err != nil {
		t.Fatalf("restored noop run: applied=%d err=%v", applied, err)
	}
	const privateTable = "private_postcondition_canary"
	badCheck := opts(baseFS()).WithChecks(migrate.Check{Name: "private.query", SQL: "SELECT true FROM app." + privateTable})
	applied, err = migrate.Run(t.Context(), badCheck)
	if applied != 0 || !errors.Is(err, migrate.ErrPostconditions) || !strings.Contains(err.Error(), "private.query: query failed") {
		t.Errorf("second postcondition got applied=%d err=%v, want query failure at private.query", applied, err)
	}
	_, hasDriverError := errors.AsType[*pgconn.PgError](err)
	if hasDriverError || (err != nil && strings.Contains(err.Error(), privateTable)) {
		t.Errorf("postcondition leaked a PostgreSQL error: %v", err)
	}
	for _, query := range []string{
		"SELECT true WHERE false",
		"SELECT true UNION ALL SELECT true",
		"SELECT true, true",
		"SELECT 'true'::text",
		"SELECT NULL::boolean",
		"SELECT true; SELECT false",
		"SELECT 1 / i = 1 FROM (VALUES (1), (0)) AS input(i)",
	} {
		invalid := opts(baseFS()).WithChecks(migrate.Check{Name: "invalid", SQL: query})
		if n, err := migrate.Run(t.Context(), invalid); n != 0 || !errors.Is(err, migrate.ErrPostconditions) {
			t.Errorf("invalid predicate %q returned (%d, %v), want no changes and ErrPostconditions", query, n, err)
		}
	}

	edited := baseFS()
	edited["00001_initial.sql"] = &fstest.MapFile{Data: []byte(mig1 + "-- edited\n")}
	edited["00003_blocked.sql"] = &fstest.MapFile{Data: []byte("-- +goose Up\nCREATE TABLE app.blocked(id int);\n")}
	if _, err := migrate.Run(t.Context(), opts(edited)); !errors.Is(err, migrate.ErrHistory) || !strings.Contains(err.Error(), "checksum mismatch for 00001_initial.sql") {
		t.Fatalf("modified applied migration got %v, want ErrHistory", err)
	}
	assert(t, admin, "SELECT to_regclass('app.blocked') IS NULL")

	renamed := fstest.MapFS{
		"00001_renamed.sql":   &fstest.MapFile{Data: []byte(mig1)},
		"00002_secondary.sql": &fstest.MapFile{Data: []byte(mig2)},
		"00003_blocked.sql":   &fstest.MapFile{Data: []byte("-- +goose Up\nCREATE TABLE app.blocked(id int);\n")},
	}
	if _, err := migrate.Run(t.Context(), opts(renamed)); !errors.Is(err, migrate.ErrHistory) || !strings.Contains(err.Error(), "filename mismatch for 00001_renamed.sql") || strings.Contains(err.Error(), "00001_initial.sql") {
		t.Fatalf("renamed applied migration got %v, want ErrHistory", err)
	}
	assert(t, admin, "SELECT to_regclass('app.blocked') IS NULL")

	deleted := fstest.MapFS{
		"00002_secondary.sql": &fstest.MapFile{Data: []byte(mig2)},
	}
	if _, err := migrate.Run(t.Context(), opts(deleted)); !errors.Is(err, migrate.ErrHistory) {
		t.Fatalf("deleted applied migration got %v, want ErrHistory", err)
	}

	withThird := baseFS()
	mig3 := "-- +goose Up\nCREATE TABLE app.third(id bigint PRIMARY KEY);\n"
	withThird["00003_third.sql"] = &fstest.MapFile{Data: []byte(mig3)}
	sql(t, admin, "INSERT INTO migrations.applied_checksums(version, filename, sha256) VALUES (3,'00003_third.sql','orphan')")
	if n, err := migrate.Run(t.Context(), opts(withThird)); n != 0 || !errors.Is(err, migrate.ErrHistory) {
		t.Fatalf("checksum without applied version: applied=%d err=%v", n, err)
	}
	sql(t, admin, "DELETE FROM migrations.applied_checksums WHERE version=3")
	sql(t, admin, "UPDATE migrations.goose_db_version SET is_applied=false WHERE version_id=2")
	if n, err := migrate.Run(t.Context(), opts(withThird)); n != 0 || !errors.Is(err, migrate.ErrHistory) {
		t.Fatalf("unapplied Goose version: applied=%d err=%v", n, err)
	}
	sql(t, admin, "UPDATE migrations.goose_db_version SET is_applied=true WHERE version_id=2")
	sql(t, admin, "ALTER TABLE migrations.applied_checksums RENAME TO saved_checksums")
	if n, err := migrate.Run(t.Context(), opts(withThird)); n != 0 || !errors.Is(err, migrate.ErrHistory) {
		t.Fatalf("missing checksum table: applied=%d err=%v", n, err)
	}
	assert(t, admin, "SELECT to_regclass('app.third') IS NULL AND to_regclass('migrations.applied_checksums') IS NULL")
	sql(t, admin, "ALTER TABLE migrations.saved_checksums RENAME TO applied_checksums")
	sql(t, admin, "DELETE FROM migrations.applied_checksums WHERE version=2")
	if n, err := migrate.Run(t.Context(), opts(withThird)); n != 0 || !errors.Is(err, migrate.ErrHistory) {
		t.Fatalf("missing checksum row: applied=%d err=%v", n, err)
	}
	assert(t, admin, "SELECT to_regclass('app.third') IS NULL AND count(*)=1 FROM migrations.applied_checksums")
	_, err = admin.Exec(t.Context(), "INSERT INTO migrations.applied_checksums (version,filename,sha256) VALUES (2,'00002_secondary.sql',$1)", sha256Hex([]byte(mig2)))
	check(t, err)
	if n, err := migrate.Run(t.Context(), opts(withThird)); n != 1 || err != nil {
		t.Fatalf("restored history: applied=%d err=%v", n, err)
	}

	sql(t, admin, "INSERT INTO app.initial(id, code) VALUES (1, 'dup'), (2, 'dup')")
	withInvalidIdx := fstest.MapFS{
		"00001_initial.sql":   &fstest.MapFile{Data: []byte(mig1)},
		"00002_secondary.sql": &fstest.MapFile{Data: []byte(mig2)},
		"00003_third.sql":     &fstest.MapFile{Data: []byte(mig3)},
		"00004_unique_code.sql": &fstest.MapFile{Data: []byte(
			"-- +goose NO TRANSACTION\n-- +goose Up\nCREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS initial_code_idx ON app.initial (code);\n",
		)},
	}
	if _, err := migrate.Run(t.Context(), opts(withInvalidIdx)); err == nil {
		t.Fatal("expected concurrent unique index build on duplicate rows to fail")
	}
	assert(t, admin, "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_index i JOIN pg_catalog.pg_class c ON c.oid=i.indexrelid WHERE c.relname='initial_code_idx' AND NOT i.indisvalid)")
	if _, err := migrate.Run(t.Context(), opts(withInvalidIdx)); !errors.Is(err, migrate.ErrPostconditions) || !strings.Contains(err.Error(), "invalid index in app schema") || strings.Contains(err.Error(), "initial_code_idx") {
		t.Errorf("rerun with invalid index got %v, want redacted ErrPostconditions for index validity", err)
	}
	sql(t, admin, "DROP INDEX app.initial_code_idx; DELETE FROM app.initial WHERE id=2")
	if applied, err := migrate.Run(t.Context(), opts(withInvalidIdx)); applied != 1 || err != nil {
		t.Fatalf("repaired concurrent unique index run: applied=%d err=%v, want applied=1 err=nil", applied, err)
	}

	withInvalidIdx["00005_revoke.sql"] = &fstest.MapFile{Data: []byte("-- +goose Up\nREVOKE SELECT ON migrations.goose_db_version FROM checksums_migrator;\n")}
	n, err := migrate.Run(t.Context(), opts(withInvalidIdx))
	assert(t, admin, "SELECT max(version_id)=5 AND (SELECT max(version)=5 FROM migrations.applied_checksums) FROM migrations.goose_db_version")
	if n != 1 || err == nil {
		t.Fatalf("lost journal access after commit: applied=%d err=%v", n, err)
	}
	sql(t, admin, "GRANT SELECT ON migrations.goose_db_version TO checksums_migrator")
	if n, err := migrate.Run(t.Context(), opts(withInvalidIdx)); n != 0 || err != nil {
		t.Fatalf("restored journal access: applied=%d err=%v", n, err)
	}
	sql(t, admin, "INSERT INTO migrations.goose_db_version(version_id, is_applied) VALUES (1, true)")
	if n, err := migrate.Run(t.Context(), opts(withInvalidIdx)); n != 0 || !errors.Is(err, migrate.ErrHistory) {
		t.Fatalf("duplicate Goose version: applied=%d err=%v, want ErrHistory", n, err)
	}
}

func testEmptyGooseVersion(t *testing.T, c *pgtest.Cluster) {
	c.Prepare(t, "ledger", "app")
	const body = "-- +goose Up\n-- reserved version\n"
	o := migrate.Options{
		Owner: "ledger", Roles: []string{"app"}, Config: c.Config("ledger_migrator"),
		Base: migrate.Input{FS: fstest.MapFS{"00007_reserved.sql": &fstest.MapFile{Data: []byte(body)}}},
	}
	for _, want := range []int{1, 0} {
		if n, err := migrate.Run(t.Context(), o); err != nil || n != want {
			t.Fatalf("reserved version: applied=%d err=%v, want %d", n, err, want)
		}
	}
	assertSQL(t, t.Context(), connect(t, c.AdminDSN("ledger")),
		"SELECT count(*)=1 FROM migrations.applied_checksums WHERE version=7 AND sha256=$1", sha256Hex([]byte(body)))
}

func testInterruptedChecksumCommit(t *testing.T, c *pgtest.Cluster) {
	for _, tc := range []struct {
		owner      string
		migration  string
		afterCrash string
	}{
		{"atomic", "-- +goose Up\nCREATE INDEX lookup ON app.items(id);\n", "to_regclass('app.lookup') IS NULL"},
		{
			"concurrent", "-- +goose NO TRANSACTION\n-- +goose Up\nCREATE INDEX CONCURRENTLY IF NOT EXISTS lookup ON app.items(id);\n",
			"EXISTS (SELECT FROM pg_index WHERE indexrelid = 'app.lookup'::regclass AND indisvalid)",
		},
	} {
		t.Run(tc.owner, func(t *testing.T) {
			c.Prepare(t, tc.owner, "app")
			admin := connect(t, c.AdminDSN(tc.owner))
			files := fstest.MapFS{
				"00001_items.sql": &fstest.MapFile{Data: []byte("-- +goose Up\nCREATE TABLE app.items(id int);\n")},
			}
			opts := migrate.Options{
				Owner: tc.owner, Roles: []string{"app"}, Config: c.Config(tc.owner + "_migrator"),
				Base: migrate.Input{FS: files},
			}
			if n, err := migrate.Run(t.Context(), opts); n != 1 || err != nil {
				t.Fatalf("bootstrap: applied=%d err=%v", n, err)
			}
			sql(t, admin, `CREATE FUNCTION public.interrupt_checksum() RETURNS trigger LANGUAGE plpgsql AS $$
				BEGIN
					PERFORM pg_terminate_backend(pg_backend_pid());
					RETURN NEW;
				END; $$;
				CREATE TRIGGER interrupt_checksum AFTER INSERT ON migrations.applied_checksums
				FOR EACH ROW WHEN (NEW.version = 3) EXECUTE FUNCTION public.interrupt_checksum()`)
			files["00002_populate.sql"] = &fstest.MapFile{Data: []byte("-- +goose Up\nINSERT INTO app.items VALUES (7);\n")}
			files["00003_lookup.sql"] = &fstest.MapFile{Data: []byte(tc.migration)}
			if n, err := migrate.Run(t.Context(), opts); n != 1 || !errors.Is(err, migrate.ErrHistory) {
				t.Fatalf("interrupted checksum: applied=%d err=%v", n, err)
			}
			assert(t, admin, "SELECT "+tc.afterCrash)
			assert(t, admin, "SELECT array_agg(version_id ORDER BY id)=ARRAY[0,1,2]::bigint[] FROM migrations.goose_db_version")
			assert(t, admin, "SELECT array_agg(version ORDER BY version)=ARRAY[1,2]::bigint[] FROM migrations.applied_checksums")
			sql(t, admin, "DROP TRIGGER interrupt_checksum ON migrations.applied_checksums")
			resume := opts
			resume.Base.VerifySQL = "SELECT pg_terminate_backend(pg_backend_pid())"
			if n, err := migrate.Run(t.Context(), resume); n != 1 || !errors.Is(err, migrate.ErrPostconditions) {
				t.Fatalf("interrupted after commit: applied=%d err=%v", n, err)
			}
			assert(t, admin, "SELECT array_agg(id)=ARRAY[7] FROM app.items")
			assert(t, admin, "SELECT indisvalid FROM pg_index WHERE indexrelid='app.lookup'::regclass")
			assert(t, admin, "SELECT array_agg(version_id ORDER BY id)=ARRAY[0,1,2,3]::bigint[] FROM migrations.goose_db_version")
			assertSQL(t, t.Context(), admin, `SELECT count(*)=1 FROM migrations.applied_checksums
				WHERE version=3 AND filename='00003_lookup.sql' AND sha256=$1`, sha256Hex([]byte(tc.migration)))
			if n, err := migrate.Run(t.Context(), opts); n != 0 || err != nil {
				t.Fatalf("after recovery: applied=%d err=%v", n, err)
			}
		})
	}
}

func testLostSessionBetweenRiverAndGoose(t *testing.T, c *pgtest.Cluster) {
	c.Prepare(t, "lostsession", "worker")
	o := migrate.Options{
		Owner: "lostsession", Roles: []string{"worker"}, Config: c.Config("lostsession_migrator"),
		Base: migrate.Input{FS: fstest.MapFS{
			"00001_river.sql": &fstest.MapFile{Data: []byte(platformSchema(t, "jobs/jobsmigrate/schema.sql"))},
		}},
		River: jobsmigrate.WorkerOnly(),
	}
	o.River.Apply = func(ctx context.Context, pool *pgxpool.Pool) error {
		if err := jobsmigrate.Apply(ctx, pool); err != nil {
			return err
		}
		pool.Reset()
		return nil
	}
	const want = "migration_session stage=goose cleanup=migration_session"
	if n, err := migrate.Run(t.Context(), o); n != 0 || err == nil || err.Error() != want {
		t.Fatalf("lost session: applied=%d err=%v, want 0 and %q", n, err, want)
	}
	admin := connect(t, c.AdminDSN("lostsession"))
	assert(t, admin, "SELECT to_regclass('app.river_migration') IS NOT NULL AND NOT EXISTS (SELECT FROM migrations.applied_checksums)")
	o.River = jobsmigrate.WorkerOnly()
	if n, err := migrate.Run(t.Context(), o); n != 1 || err != nil {
		t.Fatalf("resume: applied=%d err=%v", n, err)
	}
}

func testWorkerOnlyRiver(t *testing.T, c *pgtest.Cluster) {
	c.Prepare(t, "workeronly", "app,worker")
	o := migrate.Options{
		Owner: "workeronly", Roles: []string{"app", "worker"}, Config: c.Config("workeronly_migrator"),
		Base: migrate.Input{FS: fstest.MapFS{
			"00001_river.sql": &fstest.MapFile{Data: []byte(platformSchema(t, "jobs/jobsmigrate/schema.sql"))},
		}},
		River: jobsmigrate.WorkerOnly(),
	}
	if n, err := migrate.Run(t.Context(), o); n != 1 || err != nil {
		t.Fatalf("install River: applied=%d err=%v", n, err)
	}
	app := connect(t, c.DSN("workeronly_app"))
	deny(t, app, "SELECT * FROM app.river_job")
	admin := connect(t, c.AdminDSN("workeronly"))
	o = o.WithChecks(migrate.PrimaryKey("app.river_job", "id"))
	sql(t, admin, "GRANT UPDATE(args) ON app.river_job TO workeronly_worker")
	if n, err := migrate.Run(t.Context(), o); n != 0 || !errors.Is(err, migrate.ErrPostconditions) || !strings.Contains(err.Error(), "river.worker") {
		t.Fatalf("extra worker update: applied=%d err=%v", n, err)
	}
	sql(t, admin, "REVOKE UPDATE(args) ON app.river_job FROM workeronly_worker")
	sql(t, admin, "REVOKE UPDATE(max_attempts) ON app.river_job FROM workeronly_worker")
	check(t, jobs.CheckBaseWorkerAccess(t.Context(), openPool(t, c, "workeronly_worker")))
	if n, err := migrate.Run(t.Context(), o); n != 0 || !errors.Is(err, migrate.ErrPostconditions) || !strings.Contains(err.Error(), "river.worker") {
		t.Fatalf("missing max_attempts grant: applied=%d err=%v", n, err)
	}
	sql(t, admin, "GRANT UPDATE(max_attempts) ON app.river_job TO workeronly_worker")
	if n, err := migrate.Run(t.Context(), o); n != 0 || err != nil {
		t.Fatalf("restored worker grants: applied=%d err=%v", n, err)
	}
	o.River = jobsmigrate.AppEnqueue()
	if n, err := migrate.Run(t.Context(), o); n != 0 || !errors.Is(err, migrate.ErrPostconditions) || !strings.Contains(err.Error(), "river.app_producer") {
		t.Fatalf("missing producer grants: applied=%d err=%v", n, err)
	}
	o.Extra = []migrate.Input{{FS: fstest.MapFS{
		"00002_enqueue_app.sql": &fstest.MapFile{Data: []byte(platformSchema(t, "jobs/jobsmigrate/enqueue_app.sql"))},
	}}}
	if n, err := migrate.Run(t.Context(), o); n != 1 || err != nil {
		t.Fatalf("add producer: applied=%d err=%v", n, err)
	}
	sql(t, app, "SELECT * FROM app.river_job")
	deny(t, app, "UPDATE app.river_job SET state='completed'")
}

func testPlatformSnapshots(t *testing.T, c *pgtest.Cluster) {
	c.Prepare(t, "service", "app,worker")
	snapshot := func(path string) *fstest.MapFile {
		return &fstest.MapFile{Data: []byte(platformSchema(t, path))}
	}
	files := fstest.MapFS{
		"00001_receipt.sql":      snapshot("idempotency/schema.sql"),
		"00002_inbox.sql":        snapshot("messaging/inbox/schema.sql"),
		"00003_sessions.sql":     snapshot("identity/browser/schema.sql"),
		"00004_sessions_app.sql": snapshot("identity/browser/grant_app.sql"),
	}
	base := migrate.Options{
		Owner: "service", Roles: []string{"app", "worker"}, Config: c.Config("service_migrator"),
		Base: migrate.Input{FS: files},
	}.WithChecks(migrate.Receipts(), migrate.Inbox(), migrate.Sessions())
	if n, err := migrate.Run(t.Context(), base); n != 4 || err != nil {
		t.Fatalf("install without River: applied=%d err=%v", n, err)
	}
	app := connect(t, c.DSN("service_app"))
	worker := connect(t, c.DSN("service_worker"))
	assert(t, app, "SELECT to_regclass('app.river_job') IS NULL")
	sql(t, app, `INSERT INTO app.identity_sessions VALUES ('h', gen_random_uuid(), 'issuer', 'client', 'subject', 'id', now(), now())`)
	sql(t, worker, "SELECT * FROM app.inbox")
	deny(t, worker, "SELECT * FROM app.request_receipt")
	deny(t, worker, "SELECT * FROM app.identity_sessions")
	deny(t, worker, "SELECT * FROM app.identity_session_revocations")
	deny(t, app, "SELECT * FROM app.inbox")
	deny(t, app, "DELETE FROM app.request_receipt")

	mailProfile := func(river migrate.River, mail string) migrate.Options {
		opts := base.WithChecks(
			migrate.Check{Name: "mail", SQL: mail},
			migrate.Check{Name: "mail.schema", SQL: mailmigrate.VerifySchemaSQL},
		)
		opts.River = river
		return opts
	}
	files["00005_river.sql"] = snapshot("jobs/jobsmigrate/schema.sql")
	files["00006_mail.sql"] = snapshot("mail/mailenqueue/schema.sql")
	o := mailProfile(jobsmigrate.WorkerOnly(), mailmigrate.VerifyMailDeliveryOnlySQL)
	if n, err := migrate.Run(t.Context(), o); n != 2 || err != nil {
		t.Fatalf("add worker: applied=%d err=%v", n, err)
	}
	assert(t, app, "SELECT subject='subject' FROM app.identity_sessions")
	deny(t, app, "INSERT INTO app.mail_deliveries(delivery_id) VALUES (gen_random_uuid())")
	deny(t, worker, "INSERT INTO app.mail_deliveries(delivery_id) VALUES (gen_random_uuid())")
	sql(t, worker, "SELECT * FROM app.mail_deliveries")
	files["00007_enqueue_app.sql"] = snapshot("jobs/jobsmigrate/enqueue_app.sql")
	files["00008_mail_app.sql"] = snapshot("mail/mailenqueue/enqueue_app.sql")
	o = mailProfile(jobsmigrate.AppEnqueue(), mailmigrate.VerifyMailWithAppEnqueueSQL)
	if n, err := migrate.Run(t.Context(), o); n != 2 || err != nil {
		t.Fatalf("add API producer: applied=%d err=%v", n, err)
	}
	const enqueue = `INSERT INTO app.mail_deliveries
		(delivery_id, delivery_key, source_kind, source_id, template_name, template_version, send_by)
		VALUES (gen_random_uuid(), current_user, 'transaction', gen_random_uuid(), 'receipt', 1, now())`
	sql(t, app, enqueue)
	deny(t, worker, enqueue)
	deny(t, app, "SELECT * FROM app.mail_deliveries")
	deny(t, app, "CREATE TABLE app.unexpected(id integer)")
	files["00009_mail_worker.sql"] = snapshot("mail/mailenqueue/enqueue_worker.sql")
	o = mailProfile(jobsmigrate.AppEnqueue(), mailmigrate.VerifyMailWithAppAndWorkerEnqueueSQL)
	if n, err := migrate.Run(t.Context(), o); n != 1 || err != nil {
		t.Fatalf("add worker producer: applied=%d err=%v", n, err)
	}
	sql(t, worker, enqueue)
	assert(t, worker, "SELECT count(*)=2 FROM app.mail_deliveries")
	deny(t, worker, "UPDATE app.mail_deliveries SET source_id=gen_random_uuid()")
	deny(t, worker, "ALTER TABLE app.mail_deliveries DROP COLUMN source_id")
	admin := connect(t, c.AdminDSN("service"))
	sql(t, admin, "CREATE ROLE service_diagnostics; GRANT SELECT (event_id) ON app.inbox TO service_diagnostics")
	if n, err := migrate.Run(t.Context(), o); n != 0 || err != nil {
		t.Fatalf("diagnostic column grant: applied=%d err=%v", n, err)
	}
	plan, err := o.Plan()
	check(t, err)
	assertSQL(t, t.Context(), admin, "SELECT array_agg(filename ORDER BY version)=$1 FROM migrations.applied_checksums", plan.Files)
	for _, drift := range []string{
		"INSERT(status) ON app.mail_deliveries",
		"UPDATE(response) ON app.request_receipt",
		"SELECT(event_id) ON app.inbox",
		"TRUNCATE ON app.identity_sessions",
	} {
		sql(t, admin, "GRANT "+drift+" TO service_app")
		if n, err := migrate.Run(t.Context(), o); n != 0 || !errors.Is(err, migrate.ErrPostconditions) {
			t.Fatalf("unexpected %s: applied=%d err=%v", drift, n, err)
		}
		sql(t, admin, "REVOKE "+drift+" FROM service_app")
	}
	sql(t, admin, "ALTER TABLE app.mail_deliveries ADD COLUMN extra text DEFAULT 'existing'")
	sql(t, admin, "ALTER TABLE app.mail_deliveries ALTER COLUMN extra DROP DEFAULT")
	for _, drift := range []struct{ breakSQL, repairSQL string }{
		{"ALTER TABLE app.mail_deliveries ALTER COLUMN extra SET NOT NULL", "ALTER TABLE app.mail_deliveries ALTER COLUMN extra DROP NOT NULL"},
		{"ALTER TABLE app.mail_deliveries DROP CONSTRAINT mail_deliveries_delivery_key_key", "ALTER TABLE app.mail_deliveries ADD UNIQUE (delivery_key)"},
		{"ALTER TABLE app.mail_deliveries DROP CONSTRAINT mail_deliveries_pkey", "ALTER TABLE app.mail_deliveries ADD PRIMARY KEY (delivery_id)"},
		{"ALTER TABLE app.mail_deliveries ALTER COLUMN send_by TYPE timestamptz(0)", "ALTER TABLE app.mail_deliveries ALTER COLUMN send_by TYPE timestamptz"},
		{"ALTER TABLE app.mail_deliveries ALTER COLUMN status SET DEFAULT 'failed'", "ALTER TABLE app.mail_deliveries ALTER COLUMN status SET DEFAULT 'pending'"},
		{"ALTER TABLE app.mail_deliveries ALTER COLUMN source_kind DROP NOT NULL", "ALTER TABLE app.mail_deliveries ALTER COLUMN source_kind SET NOT NULL"},
		{"ALTER TABLE app.mail_deliveries ALTER COLUMN river_job_id TYPE text", "ALTER TABLE app.mail_deliveries ALTER COLUMN river_job_id TYPE bigint USING river_job_id::bigint"},
		{"ALTER TABLE app.identity_sessions ALTER COLUMN sid DROP NOT NULL", "ALTER TABLE app.identity_sessions ALTER COLUMN sid SET NOT NULL"},
		{"ALTER TABLE app.identity_sessions DROP COLUMN subject, ADD COLUMN subject text GENERATED ALWAYS AS (sid) STORED NOT NULL", "ALTER TABLE app.identity_sessions ALTER COLUMN subject DROP EXPRESSION"},
		{"ALTER TABLE app.identity_sessions ALTER COLUMN idle_until TYPE timestamptz(0)", "ALTER TABLE app.identity_sessions ALTER COLUMN idle_until TYPE timestamptz(6)"},
		{"ALTER TABLE app.identity_sessions ALTER COLUMN absolute_until TYPE timestamptz(3)", "ALTER TABLE app.identity_sessions ALTER COLUMN absolute_until TYPE timestamptz"},
		{"ALTER TABLE app.identity_session_revocations ALTER COLUMN expires_at TYPE timestamptz(0)", "ALTER TABLE app.identity_session_revocations ALTER COLUMN expires_at TYPE timestamptz(6)"},
		{"ALTER TABLE app.identity_sessions ALTER COLUMN sid DROP NOT NULL, ADD CONSTRAINT required_sid NOT NULL sid NOT VALID", "ALTER TABLE app.identity_sessions VALIDATE CONSTRAINT required_sid"},
		{"ALTER TABLE app.identity_session_revocations ALTER COLUMN expires_at DROP NOT NULL, ADD CONSTRAINT required_expiry NOT NULL expires_at NOT VALID", "ALTER TABLE app.identity_session_revocations VALIDATE CONSTRAINT required_expiry"},
		{"ALTER TABLE app.inbox SET UNLOGGED", "ALTER TABLE app.inbox SET LOGGED"},
		{"GRANT SELECT ON app.inbox TO service_diagnostics", "REVOKE SELECT ON app.inbox FROM service_diagnostics"},
		{"GRANT SELECT ON app.inbox_quarantine TO PUBLIC", "REVOKE SELECT ON app.inbox_quarantine FROM PUBLIC"},
		{"GRANT UPDATE (subject) ON app.inbox TO service_diagnostics", "REVOKE UPDATE (subject) ON app.inbox FROM service_diagnostics"},
		{"ALTER TABLE app.inbox_quarantine SET UNLOGGED", "ALTER TABLE app.inbox_quarantine SET LOGGED"},
		{"ALTER TABLE app.inbox ALTER COLUMN entity_id DROP NOT NULL, ADD CONSTRAINT required_entity NOT NULL entity_id NOT VALID", "ALTER TABLE app.inbox VALIDATE CONSTRAINT required_entity"},
		{"ALTER TABLE app.inbox_quarantine ALTER COLUMN subject DROP NOT NULL, ADD CONSTRAINT required_subject NOT NULL subject NOT VALID", "ALTER TABLE app.inbox_quarantine VALIDATE CONSTRAINT required_subject"},
		{"ALTER TABLE app.identity_session_revocations ALTER COLUMN expires_at DROP NOT NULL", "ALTER TABLE app.identity_session_revocations ALTER COLUMN expires_at SET NOT NULL"},
		{"ALTER TABLE app.inbox RENAME COLUMN entity_id TO source", "ALTER TABLE app.inbox RENAME COLUMN source TO entity_id"},
		{"ALTER TABLE app.inbox DROP COLUMN subject, ADD COLUMN subject text GENERATED ALWAYS AS (stream) STORED NOT NULL", "ALTER TABLE app.inbox ALTER COLUMN subject DROP EXPRESSION"},
		{"ALTER TABLE app.inbox ALTER COLUMN stream_sequence ADD GENERATED ALWAYS AS IDENTITY", "ALTER TABLE app.inbox ALTER COLUMN stream_sequence DROP IDENTITY"},
		{"ALTER TABLE app.inbox_quarantine ALTER COLUMN stream_sequence ADD GENERATED ALWAYS AS IDENTITY", "ALTER TABLE app.inbox_quarantine ALTER COLUMN stream_sequence DROP IDENTITY"},
		{"ALTER TABLE app.request_receipt ALTER COLUMN accepted_at DROP DEFAULT", "ALTER TABLE app.request_receipt ALTER COLUMN accepted_at SET DEFAULT clock_timestamp()"},
		{"ALTER TABLE app.request_receipt ALTER COLUMN http_status ADD GENERATED ALWAYS AS IDENTITY", "ALTER TABLE app.request_receipt ALTER COLUMN http_status DROP IDENTITY"},
		{"ALTER TABLE app.request_receipt DROP CONSTRAINT request_receipt_pkey, ADD PRIMARY KEY (tenant_id, operation, idempotency_key)", "ALTER TABLE app.request_receipt DROP CONSTRAINT request_receipt_pkey, ADD PRIMARY KEY (tenant_id, principal_id, operation, idempotency_key)"},
		{"ALTER TABLE app.inbox DROP CONSTRAINT inbox_pkey, ADD PRIMARY KEY (event_id)", "ALTER TABLE app.inbox DROP CONSTRAINT inbox_pkey, ADD PRIMARY KEY (logical_consumer, event_id)"},
		{"ALTER TABLE app.inbox ALTER COLUMN applied_at DROP DEFAULT", "ALTER TABLE app.inbox ALTER COLUMN applied_at SET DEFAULT clock_timestamp()"},
		{"ALTER TABLE app.inbox_quarantine ALTER COLUMN quarantine_id DROP DEFAULT", "ALTER TABLE app.inbox_quarantine ALTER COLUMN quarantine_id SET DEFAULT gen_random_uuid()"},
		{"ALTER TABLE app.inbox_quarantine ALTER COLUMN first_seen_at DROP DEFAULT", "ALTER TABLE app.inbox_quarantine ALTER COLUMN first_seen_at SET DEFAULT clock_timestamp()"},
		{"ALTER TABLE app.inbox_quarantine ALTER COLUMN resolution_state SET DEFAULT 'resolved_discarded'", "ALTER TABLE app.inbox_quarantine ALTER COLUMN resolution_state SET DEFAULT 'investigating'"},
		{"ALTER TABLE app.inbox_quarantine RENAME COLUMN stream_sequence TO seq", "ALTER TABLE app.inbox_quarantine RENAME COLUMN seq TO stream_sequence"},
		{"ALTER TABLE app.inbox_quarantine RENAME COLUMN original_payload TO body", "ALTER TABLE app.inbox_quarantine RENAME COLUMN body TO original_payload"},
		{"DROP INDEX app.identity_sessions_logout", "CREATE INDEX identity_sessions_logout ON app.identity_sessions (issuer, client_id, sid)"},
	} {
		sql(t, admin, drift.breakSQL)
		if n, err := migrate.Run(t.Context(), o); n != 0 || !errors.Is(err, migrate.ErrPostconditions) {
			t.Errorf("accepted schema drift %s: applied=%d err=%v", drift.breakSQL, n, err)
		}
		sql(t, admin, drift.repairSQL)
	}
	sql(t, admin, "ALTER TABLE app.identity_sessions ADD COLUMN device_label text")
	sql(t, admin, "ALTER TABLE app.identity_session_revocations ADD COLUMN reason text")
	sql(t, admin, "ALTER TABLE app.inbox ALTER COLUMN stream_sequence ADD GENERATED BY DEFAULT AS IDENTITY")
	sql(t, admin, "ALTER TABLE app.inbox_quarantine ADD COLUMN operator_note text")
	if n, err := migrate.Run(t.Context(), o); n != 0 || err != nil {
		t.Fatalf("repeat: applied=%d err=%v", n, err)
	}
}

func legacyRiver() migrate.River {
	return migrate.River{
		Apply: jobsmigrate.Apply,
		Privileges: migrate.Check{
			Name: "legacy.cleanup", Requires: "worker",
			SQL: "SELECT has_table_privilege(current_database() || '_worker','app.river_job','DELETE')",
		},
	}
}

func testLocalMailPrivilegesUpgrade(t *testing.T, c *pgtest.Cluster) {
	for _, tc := range []struct {
		owner, base, wantUpgrade string
	}{
		{"booking", "booking/schema", "applied=3"},
		{"invitations", "invitations", "applied=4"},
	} {
		owner := tc.owner
		t.Run(owner, func(t *testing.T) {
			c.Prepare(t, owner, "app,worker")
			base := "../../../tests/integration/" + tc.base
			jobs := "../../../tests/integration/" + owner + "/jobs"
			const legacy = "00003_river.sql"
			n, err := migrate.Run(t.Context(), migrate.Options{
				Owner:  owner,
				Roles:  []string{"app", "worker"},
				Config: c.Config(owner + "_migrator"),
				River:  legacyRiver(),
				Base:   migrate.Input{FS: os.DirFS(base + "/migrations")},
				Extra: []migrate.Input{{FS: fstest.MapFS{
					legacy: &fstest.MapFile{Data: read(t, jobs+"/migrations/"+legacy)},
				}}},
			})
			if n != 3 || err != nil {
				t.Fatalf("previous release: applied=%d err=%v", n, err)
			}
			app := connect(t, c.DSN(owner+"_app"))
			worker := connect(t, c.DSN(owner+"_worker"))
			const insert = `INSERT INTO app.mail_deliveries
				(delivery_id, delivery_key, source_kind, source_id, template_name, template_version, send_by)
				VALUES (gen_random_uuid(), current_user, 'transaction', gen_random_uuid(), 'receipt', 1, now())`
			sql(t, app, insert)
			assert(t, worker, "SELECT has_any_column_privilege('app.mail_deliveries', 'INSERT')")
			run := func() *exec.Cmd { return c.Migration(t, jobs, owner) }
			migration(t, run(), tc.wantUpgrade)
			deny(t, worker, insert)
			assert(t, worker, "SELECT count(*)=1 AND bool_and(status='pending') FROM app.mail_deliveries")
			migration(t, run(), "applied=0")
			admin := connect(t, c.AdminDSN(owner))
			for _, change := range []struct{ breakGrant, restore, want string }{
				{"REVOKE USAGE ON SEQUENCE app.river_job_id_seq FROM " + owner + "_app", "GRANT USAGE ON SEQUENCE app.river_job_id_seq TO " + owner + "_app", `migration_postconditions check=river.app_producer cause="expected true"`},
				{"REVOKE UPDATE(provider_message_id) ON app.mail_deliveries FROM " + owner + "_worker", "GRANT UPDATE(provider_message_id) ON app.mail_deliveries TO " + owner + "_worker", `migration_postconditions check=mail.app_producer cause="expected true"`},
				{"GRANT INSERT(send_by) ON app.mail_deliveries TO " + owner + "_worker", "REVOKE INSERT(send_by) ON app.mail_deliveries FROM " + owner + "_worker", `migration_postconditions check=mail.app_producer cause="expected true"`},
			} {
				sql(t, admin, change.breakGrant)
				migration(t, run(), change.want)
				sql(t, admin, change.restore)
				migration(t, run(), "applied=0")
			}
		})
	}
}

func populated(t *testing.T, c *pgtest.Cluster) {
	c.Prepare(t, "populated", "app")
	admin := connect(t, c.AdminDSN("populated"))

	mig1 := []byte("-- +goose Up\nCREATE TABLE app.saved(id bigint PRIMARY KEY);\nINSERT INTO app.saved VALUES(42);\n")
	stage1 := migrate.Options{
		Owner:  "populated",
		Roles:  []string{"app"},
		Base:   migrate.Input{FS: fstest.MapFS{"00001_initial.sql": &fstest.MapFile{Data: mig1}}},
		Config: c.Config("populated_migrator"),
	}
	if n, err := migrate.Run(t.Context(), stage1); n != 1 || err != nil {
		t.Fatalf("seed populated database: applied=%d, %v", n, err)
	}
	assert(t, admin, "SELECT to_regclass('app.river_job') IS NULL AND to_regrole('populated_worker') IS NULL")
	sql(t, admin, "CREATE ROLE populated_worker LOGIN; GRANT USAGE ON SCHEMA app TO populated_worker; ALTER ROLE populated_worker IN DATABASE populated SET search_path = app, pg_temp")
	sql(t, admin, observeDDL)

	riverSQL := []byte(strings.ReplaceAll(string(read(t, fixture+"/orders/migrations/00002_river.sql")), "orders_", "populated_"))
	stage2 := migrate.Options{
		Owner: "populated",
		Roles: []string{"app", "worker"},
		River: legacyRiver(),
		Base: migrate.Input{
			FS: fstest.MapFS{
				"00001_initial.sql": &fstest.MapFile{Data: mig1},
				"00002_river.sql":   &fstest.MapFile{Data: riverSQL},
			},
			VerifySQL: "SELECT id=42 FROM app.saved;",
		},
		Config: c.Config("populated_migrator"),
	}
	if n, err := migrate.Run(t.Context(), stage2); n != 1 || err != nil {
		t.Fatalf("stage2 migrate: applied=%d err=%v, want applied=1 err=nil", n, err)
	}
	if n, err := migrate.Run(t.Context(), stage2); n != 0 || err != nil {
		t.Fatalf("stage2 noop migrate: applied=%d err=%v, want applied=0 err=nil", n, err)
	}
	stage2BadVerify := stage2
	stage2BadVerify.Base.VerifySQL = "SELECT id=0 FROM app.saved;"
	if _, err := migrate.Run(t.Context(), stage2BadVerify); !errors.Is(err, migrate.ErrPostconditions) {
		t.Fatalf("stage2 bad verify got %v, want ErrPostconditions", err)
	}

	fresh := connect(t, c.AdminDSN("populated"))
	assert(t, fresh, "SELECT count(*)=1 AND bool_and(id=42) FROM app.saved")
	assert(t, fresh, "SELECT count(DISTINCT pid)=1 AND bool_or(command LIKE '%river_migration%') AND bool_or(command LIKE '%GRANT USAGE%') FROM public.observed")
	assert(t, fresh, "SELECT count(*)=8 FROM app.river_migration")

	withoutRiver := stage2
	withoutRiver.River = migrate.River{}
	if _, err := migrate.Run(t.Context(), withoutRiver); !errors.Is(err, migrate.ErrHistory) || !strings.Contains(err.Error(), "River disabled") {
		t.Fatalf("expected River-disabled ErrHistory after disabling River, got %v", err)
	}
}

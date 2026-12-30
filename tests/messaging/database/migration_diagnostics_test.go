//go:build integration

package database_test

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"

	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

func TestMigrationDiagnostics(t *testing.T) {
	c := pgtest.Start(t)
	t.Run("provisioning", func(t *testing.T) {
		script := read(t, "../../../deploy/postgres.sql")
		provision := func(owner, roles string) error {
			cmd := exec.CommandContext(t.Context(), "docker", "exec", "-i", c.Container, "psql", "-X", "-U", "postgres", "-v", "owner="+owner, "-v", "roles="+roles)
			cmd.Stdin = bytes.NewReader(script)
			return cmd.Run()
		}
		for _, bad := range [][2]string{{"not_valid", "app"}, {"provision", "admin"}} {
			err := provision(bad[0], bad[1])
			if exit, ok := errors.AsType[*exec.ExitError](err); !ok || exit.ExitCode() != 3 {
				t.Errorf("expected a psql script error for %v, got %v", bad, err)
			}
		}
		check(t, provision("provision", "app,worker"))
		admin := connect(t, c.AdminDSN("provision"))
		assert(t, admin, `SELECT has_database_privilege('provision_migrator','provision','CONNECT')
  AND NOT has_database_privilege('provision_app','provision','CONNECT')
  AND NOT has_database_privilege('provision_worker','provision','CONNECT')
  AND to_regrole('not_valid_app') IS NULL`)
		c.Prepare(t, "alpha", "app")
		c.Prepare(t, "neighbor", "app")
		owner := connect(t, c.DSN("alpha_migrator"))
		app := connect(t, c.DSN("alpha_app"))
		sql(t, owner, "CREATE TABLE app.future (id bigint GENERATED ALWAYS AS IDENTITY); CREATE FUNCTION app.future_value() RETURNS int LANGUAGE sql AS 'SELECT 42';")
		sql(t, owner, "INSERT INTO app.future DEFAULT VALUES")
		assert(t, owner, "SELECT app.future_value()=42 AND (SELECT id=1 FROM app.future)")
		for _, stmt := range []string{
			"SELECT id FROM app.future",
			"SELECT app.future_value()",
			"SELECT setval('app.future_id_seq',100)",
			"SELECT nextval('app.future_id_seq')",
		} {
			deny(t, app, stmt)
		}
		for _, role := range []string{"alpha_app", "alpha_migrator", "neighbor_app", "neighbor_migrator"} {
			conn := connect(t, c.DSN(role))
			for _, stmt := range []string{"CREATE TEMP TABLE extra(i int)", "CREATE SCHEMA extra", "CREATE TABLE public.extra(i int)"} {
				deny(t, conn, stmt)
			}
			db, other := "alpha", "neighbor"
			if strings.HasPrefix(role, "neighbor_") {
				db, other = "neighbor", "alpha"
			}
			cross := strings.Replace(c.DSN(role), "/"+db+"?", "/"+other+"?", 1)
			if conn, err := pgx.Connect(t.Context(), cross); conn != nil || state(err) != pgerrcode.InsufficientPrivilege {
				t.Fatalf("expected cross-database denial for %s, got %s (%v)", role, state(err), err)
			}
		}
	})
	t.Run("diagnostics", func(t *testing.T) {
		c.Prepare(t, "studio", "app")
		dir := t.TempDir()
		command := func() *exec.Cmd {
			cmd := c.Migration(t, "testdata/diagnostics", "studio")
			cmd.Dir = dir
			return cmd
		}
		check(t, os.WriteFile(dir+"/00001_devices.sql", []byte("-- +goose Up\nCREATE TABLE app.devices(id int);\n"), 0o600))
		second := dir + "/00002_checkout.sql"
		check(t, os.WriteFile(second, []byte("-- +goose Up\nSELECT \""+probe.Marker+"\" FROM app.devices;\n"), 0o600))
		plan := command()
		plan.Args = append(plan.Args, "--plan")
		plan.Env = []string{}
		out, err := plan.CombinedOutput()
		check(t, err)
		if string(out) != `{"owner":"studio","roles":["app"],"files":["00001_devices.sql","00002_checkout.sql"],"checks":["app_indexes","runtime_roles"]}` {
			t.Fatal("unexpected offline plan")
		}
		fail := func(cmd *exec.Cmd, want string) {
			t.Helper()
			var stderr bytes.Buffer
			cmd.Stderr = &stderr
			stdout, err := cmd.Output()
			if bytes.Contains(stdout, []byte(probe.Marker)) || bytes.Contains(stderr.Bytes(), []byte(probe.Marker)) {
				t.Fatal("migration output exposed the secret")
			}
			exit, ok := errors.AsType[*exec.ExitError](err)
			if !ok || exit.ExitCode() != 1 || len(stdout) != 0 || stderr.String() != want+"\n" {
				t.Fatalf("expected exit 1, empty stdout and stderr %q, got %v with %d stdout and %d stderr bytes", want, err, len(stdout), stderr.Len())
			}
		}
		denied := command()
		denied.Env = append(denied.Env, "DATA_PASSWORD_FILE="+c.Config("studio_app").PasswordFile)
		fail(denied, "migration_failed stage=connect sqlstate=28P01")
		fail(command(), "migration_failed stage=goose version=2 sqlstate=42703")
		admin := connect(t, c.AdminDSN("studio"))
		sql(t, admin, "REVOKE EXECUTE ON FUNCTION pg_advisory_unlock(bigint) FROM PUBLIC")
		fail(command(), "migration_failed stage=goose version=2 sqlstate=42703 cleanup=migration_session")
		sql(t, admin, "GRANT EXECUTE ON FUNCTION pg_advisory_unlock(bigint) TO PUBLIC")
		assert(t, admin, "SELECT array_agg(version ORDER BY version)=ARRAY[1]::bigint[] FROM migrations.applied_checksums")
		check(t, os.WriteFile(second, []byte("SELECT 'SQLSTATE 42703 "+probe.Marker+"';\n"), 0o600))
		fail(command(), "migration_failed stage=goose")
		check(t, os.WriteFile(second, []byte("-- +goose Up\nSELECT pg_terminate_backend(pg_backend_pid());\n"), 0o600))
		fail(command(), "migration_session stage=goose version=2 sqlstate=57P01 cleanup=migration_session")
		check(t, os.WriteFile(second, []byte("-- +goose Up\nSELECT id FROM app.devices;\n"), 0o600))
		sql(t, admin, "REVOKE INSERT ON migrations.applied_checksums FROM studio_migrator")
		fail(command(), "migration_history stage=goose version=2 sqlstate=42501")
		sql(t, admin, "GRANT INSERT ON migrations.applied_checksums TO studio_migrator")
		migration(t, command(), "applied=1")
		sql(t, admin, "REVOKE SELECT ON migrations.applied_checksums FROM studio_migrator")
		fail(command(), "migration_history sqlstate=42501")
		sql(t, admin, "GRANT SELECT ON migrations.applied_checksums TO studio_migrator")
		sql(t, admin, "REVOKE EXECUTE ON FUNCTION pg_try_advisory_lock(bigint) FROM PUBLIC")
		fail(command(), "migration_session stage=lock sqlstate=42501")
		sql(t, admin, "GRANT EXECUTE ON FUNCTION pg_try_advisory_lock(bigint) TO PUBLIC")
		sql(t, admin, "REVOKE EXECUTE ON FUNCTION pg_advisory_unlock(bigint) FROM PUBLIC")
		fail(command(), "migration_session stage=unlock sqlstate=42501")
		sql(t, admin, "ALTER ROLE studio_app NOLOGIN")
		fail(command(), `migration_postconditions check=runtime_roles cause="expected true" cleanup=migration_session`)
		sql(t, admin, "ALTER ROLE studio_app LOGIN")
		sql(t, admin, "GRANT EXECUTE ON FUNCTION pg_advisory_unlock(bigint) TO PUBLIC")
		sql(t, admin, "INSERT INTO app.devices VALUES (1), (1)")
		if _, err := admin.Exec(t.Context(), "CREATE UNIQUE INDEX CONCURRENTLY duplicate_device ON app.devices(id)"); err == nil {
			t.Fatal("duplicate device IDs accepted")
		}
		fail(command(), `migration_postconditions check=app_indexes cause="invalid index in app schema"`)
		sql(t, admin, "DROP INDEX app.duplicate_device")
		migration(t, command(), "applied=0")
	})
}

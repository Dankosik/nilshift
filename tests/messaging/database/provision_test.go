//go:build integration

package database_test

import (
	"bytes"
	"errors"
	"os/exec"
	"testing"

	"example.com/backend/tests/fixtures/pgtest"
)

func TestDatabaseProvisioning(t *testing.T) {
	c := pgtest.Start(t)
	sql := read(t, "../../../deploy/postgres.sql")
	provision := func(owner, roles string) error {
		cmd := exec.CommandContext(t.Context(), "docker", "exec", "-i", c.Container, "psql", "-X", "-U", "postgres", "-v", "owner="+owner, "-v", "roles="+roles)
		cmd.Stdin = bytes.NewReader(sql)
		return cmd.Run()
	}
	for _, bad := range [][2]string{{"not_valid", "app"}, {"studio", "admin"}} {
		err := provision(bad[0], bad[1])
		if exit, ok := errors.AsType[*exec.ExitError](err); !ok || exit.ExitCode() != 3 {
			t.Errorf("expected a psql script error for %v, got %v", bad, err)
		}
	}
	check(t, provision("studio", "app,worker"))
	admin := connect(t, c.AdminDSN("studio"))
	assert(t, admin, `SELECT has_database_privilege('studio_migrator','studio','CONNECT')
  AND NOT has_database_privilege('studio_app','studio','CONNECT')
  AND NOT has_database_privilege('studio_worker','studio','CONNECT')
  AND to_regrole('not_valid_app') IS NULL`)
}

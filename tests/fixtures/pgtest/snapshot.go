//go:build integration

package pgtest

import (
	"crypto/rand"
	"testing"
)

func (c *Cluster) Snapshot(t *testing.T, database string) func() {
	t.Helper()
	archive := "/tmp/" + rand.Text() + ".dump"
	run(t, "", "docker", "exec", c.Container, "pg_dump", "-U", "postgres", "-Fc", "-f", archive, database)
	return func() {
		t.Helper()
		run(t, "", "docker", "exec", c.Container, "pg_restore", "-U", "postgres", "-d", "postgres",
			"--clean", "--create", "--exit-on-error", archive)
	}
}

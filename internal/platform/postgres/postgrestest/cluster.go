package postgrestest

import (
	"bytes"
	"crypto/rand"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"example.com/backend/internal/platform/postgres"
)

const passwordMarker = "smoke-sensitive-probe"

// Cluster manages an ephemeral local Docker PostgreSQL server and its per-role
// credentials and compiled migrator binaries.
type Cluster struct {
	// Container is the Docker container ID of the running PostgreSQL instance.
	Container string
	address   string
	caFile    string
	root      string
	dir       string
	migrators map[string]string
	passwords map[string]string
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// StartCluster starts an ephemeral TLS + SCRAM-SHA-256 PostgreSQL container
// bound to loopback and removes it on t.Cleanup. If passwords is non-nil,
// generated role passwords are recorded there for leak assertions.
func StartCluster(t *testing.T, root string, passwords map[string]string) *Cluster {
	t.Helper()
	c := &Cluster{root: root, dir: t.TempDir(), passwords: passwords, migrators: make(map[string]string)}
	c.Container, c.address, c.caFile = startServer(t, c.password("postgres"))
	return c
}

func (c *Cluster) password(login string) []byte {
	pw := passwordMarker + "-" + rand.Text()
	if c.passwords != nil {
		c.passwords[login] = pw
	}
	return []byte(pw)
}

func (c *Cluster) initialize(t *testing.T, owner, roles string) {
	t.Helper()
	sql, err := os.ReadFile(filepath.Join(c.root, "deploy", "postgres.sql"))
	check(t, err)
	PSQL(t, c.Container, "postgres", string(sql), "-v", "owner="+owner, "-v", "roles="+roles)
	c.login(t, owner, "migrator")
}

func (c *Cluster) login(t *testing.T, owner, roles string) {
	t.Helper()
	var grants strings.Builder
	for role := range strings.SplitSeq(roles, ",") {
		login := owner + "_" + role
		pw := c.password(login)
		check(t, os.WriteFile(c.Config(login).PasswordFile, pw, 0o600))
		fmt.Fprintf(&grants, "ALTER ROLE %s PASSWORD '%s';\n", login, pw)
		if role != "migrator" {
			fmt.Fprintf(&grants, "GRANT CONNECT ON DATABASE %q TO %s;\n", owner, login)
		}
	}
	PSQL(t, c.Container, "postgres", grants.String())
}

// Prepare initializes the database and roles for owner using deploy/postgres.sql
// and provisions passwords and CONNECT grants for the comma-separated roles.
func (c *Cluster) Prepare(t *testing.T, owner, roles string) {
	t.Helper()
	c.initialize(t, owner, roles)
	c.login(t, owner, roles)
}

func (c *Cluster) build(t *testing.T, source string) string {
	t.Helper()
	source, err := filepath.Abs(source)
	check(t, err)
	path, ok := c.migrators[source]
	if !ok {
		path = filepath.Join(c.dir, fmt.Sprintf("migrate-%d", len(c.migrators)))
		cmd := exec.CommandContext(t.Context(), "go", "build", "-o", path, ".") //nolint:gosec // G204: output is in the cluster's private test directory.
		cmd.Dir = source
		run(t, cmd)
		c.migrators[source] = path
	}
	return path
}

func (c *Cluster) migration(t *testing.T, path, owner string) *exec.Cmd {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), path)
	cmd.Dir = c.dir
	cfg := c.Config(owner + "_migrator")
	cmd.Env = []string{"DATA_ADDRESS=" + cfg.Address, "DATA_PASSWORD_FILE=" + cfg.PasswordFile, "DATA_CA_FILE=" + cfg.CAFile}
	return cmd
}

// Migration builds source/cmd/migrate (cached per source path) and returns an
// *exec.Cmd configured with owner_migrator environment variables.
func (c *Cluster) Migration(t *testing.T, source, owner string) *exec.Cmd {
	t.Helper()
	return c.migration(t, c.build(t, filepath.Join(source, "cmd", "migrate")), owner)
}

// Provision builds source/cmd/migrate, reads its --plan output, initializes
// the owner database and roles, runs migrations, and returns the Database.
func (c *Cluster) Provision(t *testing.T, source string) *Database {
	t.Helper()
	return c.provision(t, c.build(t, filepath.Join(source, "cmd", "migrate")))
}

func runMigration(t *testing.T, cmd *exec.Cmd, owner string) string {
	t.Helper()
	out, err := cmd.CombinedOutput()
	if bytes.Contains(out, []byte(passwordMarker)) {
		t.Fatal("credential in migration output")
	}
	if err != nil {
		t.Fatalf("migrate %s: %v: %s", owner, err, out)
	}
	return strings.TrimSpace(string(out))
}

// Config returns a postgres.Config (MaxConns 8) for login (formatted as
// <owner>_<role>) against this cluster.
func (c *Cluster) Config(login string) postgres.Config {
	owner, _, _ := strings.Cut(login, "_")
	return postgres.Config{
		Address:      c.address,
		Database:     owner,
		User:         login,
		PasswordFile: filepath.Join(c.dir, login),
		CAFile:       c.caFile,
		MaxConns:     8,
	}
}

package postgrestest

import (
	"context"
	"encoding/json/v2"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/postgres"
)

// Database represents a provisioned, migrated database inside a local Cluster
// together with role configs for the roles declared by its migrator plan.
type Database struct {
	App, Worker, Webhook postgres.Config
	cluster              *Cluster
	path, owner          string
}

// Start launches a new local PostgreSQL Cluster and provisions the service
// described by the migrator command directory.
func Start(t *testing.T, migrator string) *Database {
	t.Helper()
	mod := exec.CommandContext(t.Context(), "go", "env", "GOMOD")
	mod.Dir = migrator
	root := filepath.Dir(run(t, mod))
	c := StartCluster(t, root, nil)
	return c.provision(t, c.build(t, migrator))
}

func (c *Cluster) provision(t *testing.T, path string) *Database {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), path, "--plan")
	cmd.Dir = c.dir
	cmd.Env = []string{}
	out := runMigration(t, cmd, "--plan")
	var plan struct {
		Owner string   `json:"owner"`
		Roles []string `json:"roles"`
	}
	if json.Unmarshal([]byte(out), &plan) != nil || !postgres.ValidOwner(plan.Owner) || len(plan.Roles) == 0 {
		t.Fatal("invalid migration plan")
	}
	db := &Database{cluster: c, path: path, owner: plan.Owner}
	for _, role := range plan.Roles {
		cfg := c.Config(plan.Owner + "_" + role)
		switch role {
		case "app":
			db.App = cfg
		case "worker":
			db.Worker = cfg
		case "webhook":
			db.Webhook = cfg
		default:
			t.Fatal("invalid migration role")
		}
	}
	roles := strings.Join(plan.Roles, ",")
	c.initialize(t, plan.Owner, roles)
	db.Migrate(t)
	c.login(t, plan.Owner, roles)
	return db
}

// MigratorConn opens a single-connection migrator session for test setup or
// lock-barrier control and releases it on t.Cleanup.
func (d *Database) MigratorConn(t *testing.T) *pgx.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cfg := d.cluster.Config(d.owner + "_migrator")
	cfg.MaxConns = 1
	pool, err := postgres.NewMigrationPool(ctx, d.owner, cfg)
	check(t, err)
	t.Cleanup(pool.Close)
	conn, err := pool.Acquire(ctx)
	check(t, err)
	t.Cleanup(conn.Release)
	return conn.Conn()
}

// Migrate runs the compiled migrator binary against d and returns its output,
// failing t on error or credential leakage.
func (d *Database) Migrate(t *testing.T) string {
	t.Helper()
	return runMigration(t, d.cluster.migration(t, d.path, d.owner), d.owner)
}

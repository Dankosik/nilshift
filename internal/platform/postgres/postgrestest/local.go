package postgrestest

import (
	"encoding/json/v2"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"example.com/backend/internal/platform/postgres"
)

type Database struct {
	App, Worker, Webhook postgres.Config
	cluster              *Cluster
	path, owner          string
}

func Start(t *testing.T, migrator string) *Database {
	t.Helper()
	mod := exec.CommandContext(t.Context(), "go", "env", "GOMOD")
	mod.Dir = migrator
	root := filepath.Dir(run(t, mod))
	c := StartCluster(t, root, nil)
	path := c.build(t, migrator)
	cmd := exec.CommandContext(t.Context(), path, "--plan") //nolint:gosec // G204: the product migrator just built in a private test directory.
	cmd.Env = []string{}
	out, err := cmd.Output()
	check(t, err)
	var plan struct {
		Owner string   `json:"owner"`
		Roles []string `json:"roles"`
	}
	check(t, json.Unmarshal(out, &plan))
	c.provision(t, path, plan.Owner, strings.Join(plan.Roles, ","))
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
		}
	}
	return db
}

func (d *Database) Migrate(t *testing.T) string {
	t.Helper()
	return runMigration(t, d.cluster.migration(t, d.path, d.owner), d.owner)
}

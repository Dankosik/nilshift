//go:build integration

package pgtest

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/probe"
)

func (c *Cluster) WebhookOperator(t *testing.T, admin *pgx.Conn, sourceID string) *pgxpool.Pool {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	owner := admin.Config().Database
	cfg := c.Config(owner + "_operator")
	password := probe.Password()
	check(t, os.WriteFile(cfg.PasswordFile, password, 0o600))
	login := pgx.Identifier{cfg.User}.Sanitize()
	root, err := repoRoot()
	check(t, err)
	grants, err := os.ReadFile(filepath.Join(root, "deploy", "webhook-operator.sql"))
	check(t, err)
	_, err = admin.Exec(ctx, "CREATE ROLE "+login+" LOGIN PASSWORD '"+string(password)+"'; "+string(grants))
	check(t, err)
	_, err = admin.Exec(ctx, "INSERT INTO app.webhook_operators(login,source_id) VALUES($1,$2)", cfg.User, sourceID)
	check(t, err)
	pool, err := postgres.NewOperatorPool(ctx, owner, cfg)
	check(t, err)
	t.Cleanup(pool.Close)
	return pool
}

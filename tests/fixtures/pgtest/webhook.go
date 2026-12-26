//go:build integration

package pgtest

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/tests/fixtures/probe"
)

func WebhookOperator(t *testing.T, admin *pgx.Conn, sourceID string) *pgxpool.Pool {
	t.Helper()
	ctx := t.Context()
	cfg, err := pgxpool.ParseConfig(admin.Config().ConnString())
	check(t, err)
	cfg.ConnConfig = admin.Config().Copy()
	cfg.ConnConfig.User = cfg.ConnConfig.Database + "_webhook_operator"
	cfg.ConnConfig.Password = string(probe.Password())
	login := pgx.Identifier{cfg.ConnConfig.User}.Sanitize()
	root, err := repoRoot()
	check(t, err)
	grants, err := os.ReadFile(filepath.Join(root, "deploy", "webhook-operator.sql"))
	check(t, err)
	_, err = admin.Exec(ctx, "CREATE ROLE "+login+" LOGIN PASSWORD '"+cfg.ConnConfig.Password+"'; "+string(grants))
	check(t, err)
	_, err = admin.Exec(ctx, "INSERT INTO app.webhook_operators(login,source_id) VALUES($1,$2)", cfg.ConnConfig.User, sourceID)
	check(t, err)
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	check(t, err)
	t.Cleanup(pool.Close)
	return pool
}

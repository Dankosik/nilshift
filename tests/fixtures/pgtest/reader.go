//go:build integration

package pgtest

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"example.com/backend/tests/fixtures/probe"
)

func (c *Cluster) ProvisionReader(t *testing.T, owner, projection string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	admin, err := pgx.Connect(ctx, c.AdminDSN(owner))
	check(t, err)
	defer func() { check(t, admin.Close(ctx)) }()
	script, err := os.ReadFile(filepath.Join(c.root, "deploy", "reader.sql"))
	check(t, err)
	login := owner + "_reader"
	password := probe.Password()
	check(t, pgx.BeginFunc(ctx, admin, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT set_config('nilshift.reader_view', $1, true)", projection); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, "CREATE ROLE "+pgx.Identifier{login}.Sanitize()+" LOGIN PASSWORD '"+string(password)+"'; "+string(script))
		return err
	}))
	c.passwords[login] = string(password)
	check(t, os.WriteFile(c.Config(login).PasswordFile, password, 0o600))
}

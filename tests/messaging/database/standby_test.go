//go:build integration

package database_test

import (
	"context"
	"errors"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

func TestPoolsRejectStandbyUntilPromotion(t *testing.T) {
	t.Parallel()
	c := pgtest.Start(t)
	c.Prepare(t, "orders", "app,worker")
	ctx := t.Context()
	check(t, exec.CommandContext(ctx, "docker", "exec", c.Container, "sh", "-ec", `touch "$PGDATA/standby.signal"`).Run())
	c.Stop(t)
	check(t, exec.CommandContext(ctx, "docker", "start", c.Container).Run())
	probe.WaitPostgres(t, c.Container)
	if probe.PSQL(t, c.Container, "postgres", "SELECT pg_is_in_recovery()") != "t" {
		t.Fatal("expected a readable standby")
	}
	address, err := exec.CommandContext(ctx, "docker", "port", c.Container, "5432/tcp").Output()
	check(t, err)
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	var pools []*pgxpool.Pool
	for _, profile := range []struct {
		login string
		open  func(context.Context, string, postgres.Config) (*pgxpool.Pool, error)
	}{
		{"orders_app", postgres.NewPool},
		{"orders_app", postgres.NewPrimaryReadPool},
		{"orders_worker", postgres.NewWorkerPool},
		{"orders_migrator", postgres.NewMigrationPool},
	} {
		cfg := c.Config(profile.login)
		cfg.Address = strings.TrimSpace(string(address))
		cfg.MaxConns = 1
		pool, err := profile.open(ctx, "orders", cfg)
		check(t, err)
		t.Cleanup(pool.Close)
		if err := pool.Ping(ctx); !errors.Is(err, postgres.ErrTarget) {
			t.Fatalf("%s on standby: expected target refusal, got %T", profile.login, err)
		}
		pools = append(pools, pool)
	}
	if probe.PSQL(t, c.Container, "postgres", "SELECT pg_promote(true, 10)") != "t" {
		t.Fatal("standby failed to promote")
	}
	for _, pool := range pools {
		check(t, pool.Ping(ctx))
	}
}

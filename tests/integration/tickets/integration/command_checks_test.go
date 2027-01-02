//go:build integration

package integration_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/web/bearerapi"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/tickettest"
	"example.com/backend/tests/integration/tickets/internal/app"
)

func testTicketCommandChecks(t *testing.T, cluster *pgtest.Cluster) {
	t.Helper()
	ctx := t.Context()
	admin := tickettest.Connect(t, cluster.AdminDSN("tickets"))
	cfg, err := pgxpool.ParseConfig(cluster.DSN("tickets_app"))
	tickettest.Check(t, err)
	cfg.MaxConns = 1
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	tickettest.Check(t, err)
	defer pool.Close()

	mount := func() (bearerapi.API, *proc.Resources) {
		t.Helper()
		var api bearerapi.API
		resources, err := proc.Assemble(func(life *proc.Scope) error {
			var err error
			api, err = app.Mount(pool, app.Config{TenantID: tickettest.TenantID}, life)
			return err
		})
		tickettest.Check(t, err)
		return api, resources
	}
	api, resources := mount()
	defer func() { tickettest.Check(t, resources.Close(ctx)) }()
	tickettest.Check(t, api.Startup(ctx))
	tickettest.Check(t, resources.CheckAccess(ctx))
	_, err = admin.Exec(ctx, "ALTER TABLE app.request_receipt ALTER COLUMN accepted_at DROP DEFAULT")
	tickettest.Check(t, err)
	t.Cleanup(func() {
		cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		_, _ = admin.Exec(cleanCtx, "ALTER TABLE app.request_receipt ALTER COLUMN accepted_at SET DEFAULT clock_timestamp()")
	})
	if !api.Ready(ctx) || resources.CheckAccess(ctx) != nil {
		t.Fatal("readiness repeated the startup schema check")
	}
	next, fresh := mount()
	defer func() { tickettest.Check(t, fresh.Close(ctx)) }()
	tickettest.Check(t, next.Startup(ctx))
	for attempt := range 2 {
		if err := fresh.CheckAccess(ctx); !errors.Is(err, postgres.ErrTarget) {
			t.Fatalf("startup attempt %d without a receipt timestamp default = %v, want target rejection", attempt+1, err)
		}
	}
	_, err = admin.Exec(ctx, "ALTER TABLE app.request_receipt ALTER COLUMN accepted_at SET DEFAULT clock_timestamp()")
	tickettest.Check(t, err)
	tickettest.Check(t, fresh.CheckAccess(ctx))
}

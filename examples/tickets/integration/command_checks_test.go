//go:build integration

package integration_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/tickets/internal/app"
	"example.com/backend/internal/platform/bearerapi"
	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/tests/fixtures/tickettest"
)

type receiptQueries struct {
	plans, lookups atomic.Int32
}

func (q *receiptQueries) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	switch {
	case strings.HasPrefix(data.SQL, "EXPLAIN INSERT INTO app.request_receipt"):
		q.plans.Add(1)
	case strings.Contains(data.SQL, "FROM app.request_receipt"):
		q.lookups.Add(1)
	}
	return ctx
}

func (*receiptQueries) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func TestReassignmentReceiptReadiness(t *testing.T) {
	site := newAPI(t, tickettest.Start(t))
	rpc := newTicketRPC(t, site)
	conn := rpc.dial(t, portalPeer)
	ctx := t.Context()
	_, err := site.Admin.Exec(ctx, "REVOKE INSERT ON app.request_receipt FROM tickets_app")
	tickettest.Check(t, err)
	if rpcclient.Ready(ctx, conn) {
		t.Fatal("reassignment ready without receipt writes")
	}
	_, err = site.Admin.Exec(ctx, "GRANT INSERT ON app.request_receipt TO tickets_app")
	tickettest.Check(t, err)
	if !rpcclient.Ready(ctx, conn) {
		t.Fatal("reassignment did not recover after restoring receipt writes")
	}
}

func TestTicketCommandChecks(t *testing.T) {
	ctx := t.Context()
	cluster := tickettest.Start(t)
	admin := tickettest.Connect(t, cluster.AdminDSN("tickets"))
	cfg, err := pgxpool.ParseConfig(cluster.DSN("tickets_app"))
	tickettest.Check(t, err)
	var queries receiptQueries
	cfg.MaxConns = 1
	cfg.ConnConfig.Tracer = &queries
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
	if plans, lookups := queries.plans.Load(), queries.lookups.Load(); plans != 1 || lookups != 1 {
		t.Errorf("startup ran %d receipt plans and %d lookups, want one each", plans, lookups)
	}
	_, err = admin.Exec(ctx, "ALTER TABLE app.request_receipt ALTER COLUMN accepted_at DROP DEFAULT")
	tickettest.Check(t, err)
	if !api.Ready(ctx) || resources.CheckAccess(ctx) != nil {
		t.Fatal("readiness repeated the startup schema check")
	}
	if plans, lookups := queries.plans.Load(), queries.lookups.Load(); plans != 1 || lookups != 2 {
		t.Errorf("after readiness got %d plans and %d lookups, want one plan and two lookups", plans, lookups)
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
	if plans := queries.plans.Load(); plans != 2 {
		t.Fatalf("after schema repair got %d plans, want one per successful startup", plans)
	}
}

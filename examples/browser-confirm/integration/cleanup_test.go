//go:build integration

package browserconfirm_test

import (
	"context"
	"errors"
	"net/netip"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/identity/browser"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/pgtest"
)

type cleanupTrace struct {
	afterCommit context.CancelFunc
	afterDelete func()
}

func (*cleanupTrace) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	return ctx
}

func (tr *cleanupTrace) TraceQueryEnd(_ context.Context, _ *pgx.Conn, q pgx.TraceQueryEndData) {
	if q.CommandTag.Delete() && tr.afterDelete != nil {
		tr.afterDelete()
	}
	if q.CommandTag.String() == "COMMIT" && tr.afterCommit != nil {
		tr.afterCommit()
	}
}

func testSessionCleanup(t *testing.T, cluster *pgtest.Cluster, app *pgxpool.Pool) {
	ctx, stop := context.WithTimeout(t.Context(), 10*time.Second)
	defer stop()
	if _, err := app.Exec(ctx, `INSERT INTO identity_sessions
		SELECT sha256(('session-' || n)::bytea), gen_random_uuid(), 'issuer', 'client', 'employee', 'sid',
			statement_timestamp() - interval '1 minute', statement_timestamp() + interval '1 hour'
		FROM generate_series(1, 1005) n`); err != nil {
		t.Fatal(err)
	}
	remaining := func(want int) {
		t.Helper()
		var count int
		if err := app.QueryRow(ctx, "SELECT count(*) FROM identity_sessions").Scan(&count); err != nil || count != want {
			t.Fatalf("remaining = %d, want %d, err = %v", count, want, err)
		}
	}
	lock, err := app.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = postgres.Rollback(ctx, lock) }()
	if _, err := lock.Exec(ctx, "LOCK TABLE identity_sessions IN SHARE MODE"); err != nil {
		t.Fatal(err)
	}
	got, err := browser.RunSessionCleanup(ctx, app, "execute", 100*time.Millisecond)
	if !errors.Is(err, context.DeadlineExceeded) || got.Outcome != "canceled" || !got.LastSuccessAt.IsZero() || ctx.Err() != nil {
		t.Fatalf("blocked cleanup = %+v, %v", got, err)
	}
	if err := lock.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	remaining(1005)

	gate := cluster.Gate(t, "postgres")
	addr, err := netip.ParseAddrPort(gate.Config.Address)
	if err != nil {
		t.Fatal(err)
	}
	run, cancel := context.WithCancel(ctx)
	defer cancel()
	trace := &cleanupTrace{afterCommit: cancel}
	cfg := app.Config()
	cfg.ConnConfig.Port = addr.Port()
	cfg.ConnConfig.Tracer = trace
	writer, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	got, err = browser.RunSessionCleanup(run, writer, "execute", 5*time.Second)
	if !errors.Is(err, context.Canceled) || got.Outcome != "canceled" || got.ConfirmedDeletedCount == nil ||
		*got.ConfirmedDeletedCount != 1000 || !got.LastSuccessAt.IsZero() {
		t.Fatalf("canceled after first commit = %+v, %v", got, err)
	}
	remaining(5)

	trace.afterCommit, trace.afterDelete = nil, gate.Hold
	var wg sync.WaitGroup
	defer func() {
		gate.Drop()
		wg.Wait()
	}()
	wg.Go(func() {
		got, err = browser.RunSessionCleanup(ctx, writer, "execute", 5*time.Second)
	})
	gate.Wait(t)
	remaining(0)
	gate.Drop()
	wg.Wait()
	if !errors.Is(err, postgres.ErrCommitUnknown) || got.Outcome != "unknown" || got.ConfirmedDeletedCount == nil ||
		*got.ConfirmedDeletedCount != 0 || !got.LastSuccessAt.IsZero() {
		t.Fatalf("lost confirmation = %+v, %v", got, err)
	}
	got, err = browser.RunSessionCleanup(ctx, app, "execute", time.Second)
	if err != nil || got.Outcome != "ok" || got.ConfirmedDeletedCount == nil || *got.ConfirmedDeletedCount != 0 || got.LastSuccessAt.IsZero() {
		t.Fatalf("empty retry = %+v, %v", got, err)
	}
}

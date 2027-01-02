//go:build integration

package booking_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/integration/booking/internal/svc"
)

func testReservationQuery(t *testing.T, cluster *pgtest.Cluster, appCfg postgres.Config) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	admin, err := pgx.Connect(ctx, cluster.AdminDSN("booking"))
	check(t, err)
	t.Cleanup(func() {
		cleanup, stop := cleanupContext(t)
		defer stop()
		check(t, admin.Close(cleanup))
	})
	cfg := appCfg
	cfg.MaxConns = 1
	cfg.LockTimeoutMillis = 5000
	cfg.StatementTimeoutMillis = 5000
	pool, err := postgres.NewPool(ctx, "booking", cfg)
	check(t, err)
	t.Cleanup(pool.Close)
	check(t, pool.Ping(ctx))
	service := svc.Reservations{Pool: pool}

	var user uuid.UUID
	check(t, admin.QueryRow(ctx, `WITH person AS (
		INSERT INTO app.customers (issuer, subject) VALUES ('test', 'employee') RETURNING account_id
	) INSERT INTO app.office_staff (customer_id, office, rooms, manages)
		SELECT account_id, 'west', '{A}', '{}' FROM person RETURNING customer_id`).Scan(&user))
	member, err := service.OfficeStaff(ctx, user)
	check(t, err)
	tx, err := admin.Begin(ctx)
	check(t, err)
	defer func() { _ = postgres.Rollback(ctx, tx) }()
	_, err = tx.Exec(ctx, "LOCK TABLE app.reservations IN ACCESS EXCLUSIVE MODE")
	check(t, err)
	read, stop := context.WithCancel(ctx)
	var got []svc.Reservation
	var readErr error
	var wait sync.WaitGroup
	wait.Go(func() {
		got, readErr = service.ListReservations(read, member, nil, 2)
	})
	defer wait.Wait()
	defer stop()
	pgtest.AwaitSQL(t, admin, time.Second, time.Millisecond, `SELECT EXISTS (
			SELECT FROM pg_locks WHERE NOT granted AND pg_backend_pid() = ANY(pg_blocking_pids(pid)))`)
	stop()
	wait.Wait()
	if !errors.Is(readErr, context.Canceled) || got != nil {
		t.Fatalf("canceled read = %v, %v", got, readErr)
	}
	check(t, postgres.Rollback(ctx, tx))
	check(t, pool.Ping(ctx))
}

//go:build integration

package booking_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/integration/booking/internal/svc"
)

func TestReservationQuery(t *testing.T) {
	cluster := pgtest.Start(t)
	cluster.Provision(t, "..", "booking", "app")
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	admin, err := pgx.Connect(ctx, cluster.AdminDSN("booking"))
	check(t, err)
	t.Cleanup(func() {
		cleanup, stop := cleanupContext(t)
		defer stop()
		check(t, admin.Close(cleanup))
	})
	cfg := cluster.Config("booking_app")
	cfg.MaxConns = 1
	pool, err := postgres.NewPool(ctx, "booking", cfg)
	check(t, err)
	t.Cleanup(pool.Close)
	check(t, pool.Ping(ctx))
	service := svc.Reservations{Pool: pool}

	var manager uuid.UUID
	check(t, admin.QueryRow(ctx, `WITH people AS (
		INSERT INTO app.customers (issuer, subject) VALUES ('test', 'manager'), ('test', 'employee')
		RETURNING account_id, subject
	) INSERT INTO app.office_staff (customer_id, office, rooms, manages)
		SELECT account_id, 'west', '{Z,A,revoked}', '{mine,theirs}' FROM people WHERE subject = 'manager'
		RETURNING customer_id`).Scan(&manager))
	member, err := service.OfficeStaff(ctx, manager)
	check(t, err)
	page := func(after *uuid.UUID, limit int, want ...svc.Reservation) {
		t.Helper()
		got, err := service.ListReservations(ctx, member, after, limit)
		check(t, err)
		if !slices.Equal(got, want) {
			t.Fatalf("after %v limit %d got %v, want %v", after, limit, got, want)
		}
	}
	page(nil, 2)
	_, err = admin.Exec(ctx, `INSERT INTO app.reservations (reservation_id, customer_id, office, room, request_key)
		SELECT id::uuid, account_id, office, room, gen_random_uuid() FROM app.customers JOIN (VALUES
			('00000000-0000-0000-0000-000000000006', 'manager', 'west', 'A'),
			('00000000-0000-0000-0000-000000000003', 'manager', 'west', 'revoked'),
			('00000000-0000-0000-0000-000000000002', 'employee', 'west', 'theirs'),
			('00000000-0000-0000-0000-000000000005', 'manager', 'west', 'mine'),
			('00000000-0000-0000-0000-000000000001', 'manager', 'east', 'Z'),
			('00000000-0000-0000-0000-000000000004', 'manager', 'west', 'Z')
		) bookings(id, subject, office, room) USING (subject);
		UPDATE app.office_staff SET rooms = '{Z,A}'`)
	check(t, err)
	first := svc.Reservation{ID: uuid.UUID{15: 4}, Room: "Z"}
	second := svc.Reservation{ID: uuid.UUID{15: 5}, Room: "mine"}
	last := svc.Reservation{ID: uuid.UUID{15: 6}, Room: "A"}
	page(nil, 2, first, second)
	before := uuid.Nil()
	page(&before, 1, first)
	page(&first.ID, 2, second, last)
	page(&last.ID, 2)
	count, err := service.CountReservations(ctx, member)
	check(t, err)
	if count != 3 {
		t.Fatalf("count = %d, want 3", count)
	}
	room, err := service.GetReservation(ctx, member, uuid.UUID{15: 2})
	check(t, err)
	if room != "theirs" {
		t.Fatalf("managed reservation room = %q, want theirs", room)
	}

	t.Run("Cancellation", func(t *testing.T) {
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
	})
	check(t, pool.Ping(ctx))
	page(nil, 1, first)

	_, err = admin.Exec(ctx, "DELETE FROM app.reservations WHERE reservation_id = $1", first.ID)
	check(t, err)
	page(&first.ID, 2, second, last)

	_, err = admin.Exec(ctx, `WITH more AS (
		INSERT INTO app.reservations (reservation_id, customer_id, office, room, request_key)
		SELECT ('10000000-0000-0000-0000-' || lpad(i::text, 12, '0'))::uuid, customer_id, office,
			'room-' || i, gen_random_uuid() FROM app.office_staff CROSS JOIN generate_series(1, 502) i
		RETURNING room
	) UPDATE app.office_staff SET rooms = rooms || ARRAY(SELECT room FROM more)`)
	check(t, err)
	deep := uuid.MustParse("10000000-0000-0000-0000-000000000500")
	page(&deep, 2,
		svc.Reservation{ID: uuid.MustParse("10000000-0000-0000-0000-000000000501"), Room: "room-501"},
		svc.Reservation{ID: uuid.MustParse("10000000-0000-0000-0000-000000000502"), Room: "room-502"})

	_, err = admin.Exec(ctx, "UPDATE app.office_staff SET office = 'east'")
	check(t, err)
	page(nil, 2)
	page(&before, 2)
	member, err = service.OfficeStaff(ctx, manager)
	check(t, err)
	page(nil, 2, svc.Reservation{ID: uuid.UUID{15: 1}, Room: "Z"})
}

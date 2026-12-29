//go:build integration

package integration_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/integration/inventory/internal/stock"
)

func cleanupContext(t *testing.T) (context.Context, context.CancelFunc) {
	t.Helper()
	return context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
}

type warehouse struct {
	admin *pgxpool.Pool

	rrApp *pgxpool.Pool
}

func newWarehouse(t *testing.T) *warehouse {
	t.Helper()
	cluster := pgtest.Start(t)
	cluster.Provision(t, "..", "inventory", "app")
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	admin, err := pgxpool.New(ctx, cluster.AdminDSN("inventory"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admin.Close)
	rrCfg, err := pgxpool.ParseConfig(cluster.DSN("inventory_app"))
	if err != nil {
		t.Fatal(err)
	}
	rrCfg.ConnConfig.RuntimeParams["default_transaction_isolation"] = "repeatable read"
	rrApp, err := pgxpool.NewWithConfig(ctx, rrCfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rrApp.Close)
	warmPool(t, ctx, rrApp, 2)
	return &warehouse{admin: admin, rrApp: rrApp}
}

func warmPool(t *testing.T, ctx context.Context, pool *pgxpool.Pool, n int) {
	t.Helper()
	conns := make([]*pgxpool.Conn, 0, n)
	for range n {
		c, err := pool.Acquire(ctx)
		if err != nil {
			for _, held := range conns {
				held.Release()
			}
			t.Fatal(err)
		}
		conns = append(conns, c)
	}
	for _, c := range conns {
		c.Release()
	}
}

func (w *warehouse) seed(t *testing.T, tenant uuid.UUID, sku string, available int64) {
	t.Helper()
	if _, err := w.admin.Exec(t.Context(),
		"INSERT INTO app.stock_item (tenant_id, sku, available) VALUES ($1, $2, $3)",
		tenant, sku, available); err != nil {
		t.Fatal(err)
	}
}

func (w *warehouse) assertConservation(t *testing.T, tenant uuid.UUID, sku string, wantTotal, wantAvailable int64) {
	t.Helper()
	var available, openQty, confirmedQty int64
	err := w.admin.QueryRow(t.Context(), `SELECT i.available,
		COALESCE(SUM(r.quantity) FILTER (WHERE d.reservation_id IS NULL), 0),
		COALESCE(SUM(r.quantity) FILTER (WHERE d.outcome = 'confirmed'), 0)
		FROM app.stock_item i
		LEFT JOIN app.stock_reservation r ON r.tenant_id = i.tenant_id AND r.sku = i.sku
		LEFT JOIN app.stock_reservation_decision d ON d.tenant_id = r.tenant_id AND d.reservation_id = r.reservation_id
		WHERE i.tenant_id = $1 AND i.sku = $2
		GROUP BY i.available`, tenant, sku).Scan(&available, &openQty, &confirmedQty)
	if err != nil {
		t.Fatal(err)
	}
	if available != wantAvailable || available+openQty+confirmedQty != wantTotal {
		t.Fatalf("conservation failed for %s: available=%d (want %d), open=%d, confirmed=%d, total=%d (want %d)",
			sku, available, wantAvailable, openQty, confirmedQty, available+openQty+confirmedQty, wantTotal)
	}
}

func (w *warehouse) runWhileBlocked(t *testing.T, hold func(pgx.Tx), contend func(), rollback bool) {
	t.Helper()
	ctx := t.Context()
	holder, err := w.rrApp.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer holder.Release()
	tx, err := holder.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	defer func() {
		_ = postgres.Rollback(ctx, tx)
		wg.Wait()
	}()
	hold(tx)

	done := make(chan struct{})
	wg.Go(func() {
		defer close(done)
		contend()
	})
	waitBlocked(t, w.admin, holder.Conn().PgConn().PID(), "inventory_app", done)
	if rollback {
		if err := tx.Rollback(ctx); err != nil {
			t.Fatal(err)
		}
	} else if err := postgres.Commit(ctx, tx); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
}

func allowAuthorizer(context.Context, idempotency.RowQuerier, stock.Actor, stock.Action, stock.Reservation) error {
	return nil
}

func waitBlocked(t *testing.T, admin *pgxpool.Pool, holderPID uint32, waiterRole string, done <-chan struct{}) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	pending := errors.New("waiting for lock")
	earlyReturn := errors.New("contender completed without waiting on holder lock")
	if _, err := backoff.Retry(ctx, func() (struct{}, error) {
		var waiting bool
		if err := admin.QueryRow(ctx, `SELECT EXISTS (
			SELECT FROM pg_stat_activity
			WHERE usename = $2 AND pid <> $1 AND $1 = ANY(pg_blocking_pids(pid))
		)`, holderPID, waiterRole).Scan(&waiting); err != nil {
			return struct{}{}, backoff.Permanent(err)
		}
		if waiting {
			return struct{}{}, nil
		}
		select {
		case <-done:
			return struct{}{}, backoff.Permanent(earlyReturn)
		default:
			return struct{}{}, pending
		}
	}, backoff.WithBackOff(backoff.NewConstantBackOff(5*time.Millisecond)), backoff.WithMaxElapsedTime(0)); err != nil {
		t.Fatal(err)
	}
}

func TestInventoryReservations(t *testing.T) {
	w := newWarehouse(t)
	t.Run("last_unit_contention", w.testLastUnitContention)
	t.Run("savepoint", w.testReserveTxCallerManagedTxOnUnavailable)
}

func (w *warehouse) testLastUnitContention(t *testing.T) {
	tenant := uuid.NewV7()
	actor1 := stock.Actor{TenantID: tenant, PrincipalID: uuid.NewV7()}
	actor2 := stock.Actor{TenantID: tenant, PrincipalID: uuid.NewV7()}

	for _, tc := range []struct {
		name     string
		sku      string
		rollback bool
	}{
		{"commit", "LAST-COMMIT", false},
		{"rollback", "LAST-ROLLBACK", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			w.seed(t, tenant, tc.sku, 1)
			var mu sync.Mutex
			denied := make(map[uuid.UUID]bool)
			auth := func(_ context.Context, _ idempotency.RowQuerier, _ stock.Actor, _ stock.Action, target stock.Reservation) error {
				mu.Lock()
				defer mu.Unlock()
				if target.ID != uuid.Nil() && denied[target.ID] {
					return stock.ErrForbidden
				}
				return nil
			}
			store := stock.Store{DB: w.rrApp, Authorize: auth}

			req1 := stock.ReserveRequest{OrderID: uuid.NewV7(), SKU: tc.sku, Quantity: 1, Key: uuid.NewV7()}
			req2 := stock.ReserveRequest{OrderID: uuid.NewV7(), SKU: tc.sku, Quantity: 1, Key: uuid.NewV7()}
			var (
				res1     stock.Reservation
				res2     stock.Reservation
				outcome2 idempotency.Outcome
				err2     error
			)
			w.runWhileBlocked(t, func(tx pgx.Tx) {
				var changed1 bool
				var err error
				res1, changed1, err = stock.ReserveTx(ctx, tx, actor1, req1, auth)
				if err != nil || !changed1 {
					t.Fatalf("first ReserveTx failed: changed=%v err=%v", changed1, err)
				}
			}, func() {
				res2, outcome2, err2 = store.Reserve(ctx, actor2, req2)
			}, tc.rollback)

			w.assertConservation(t, tenant, tc.sku, 1, 0)
			if tc.rollback {
				if err2 != nil || outcome2 != idempotency.OutcomeCreated || res2.ID == uuid.Nil() {
					t.Fatalf("second reserve after rollback: res=%+v outcome=%q err=%v", res2, outcome2, err2)
				}
				var ok bool
				if err := w.admin.QueryRow(ctx, `SELECT count(*) = 1 AND bool_and(reservation_id = $2 AND order_id = $3 AND quantity = 1)
					FROM app.stock_reservation WHERE tenant_id = $1 AND sku = $4`,
					tenant, res2.ID, req2.OrderID, tc.sku).Scan(&ok); err != nil || !ok {
					t.Fatalf("expected only second reservation after rollback: ok=%v err=%v", ok, err)
				}
				return
			}

			if !errors.Is(err2, stock.ErrUnavailable) {
				t.Fatalf("losing reserve returned %v, want ErrUnavailable", err2)
			}
			var ok bool
			if err := w.admin.QueryRow(ctx, `SELECT count(*) = 1 AND bool_and(reservation_id = $2 AND order_id = $3 AND quantity = 1)
				FROM app.stock_reservation WHERE tenant_id = $1 AND sku = $4`,
				tenant, res1.ID, req1.OrderID, tc.sku).Scan(&ok); err != nil || !ok {
				t.Fatalf("expected only first reservation after commit: ok=%v err=%v", ok, err)
			}

			t.Cleanup(func() {
				cleanCtx, cancel := cleanupContext(t)
				defer cancel()
				_, _ = w.admin.Exec(cleanCtx, `GRANT INSERT (tenant_id, reservation_id, order_id, principal_id, request_key, sku, quantity) ON app.stock_reservation TO inventory_app;
					GRANT UPDATE (available) ON app.stock_item TO inventory_app`)
			})
			if _, err := w.admin.Exec(ctx, "REVOKE INSERT ON app.stock_reservation FROM inventory_app; REVOKE UPDATE (available) ON app.stock_item FROM inventory_app"); err != nil {
				t.Fatal(err)
			}
			replayed, replayOutcome, err := store.Reserve(ctx, actor1, req1)
			if _, restoreErr := w.admin.Exec(ctx, `GRANT INSERT (tenant_id, reservation_id, order_id, principal_id, request_key, sku, quantity) ON app.stock_reservation TO inventory_app;
				GRANT UPDATE (available) ON app.stock_item TO inventory_app`); restoreErr != nil {
				t.Fatal(restoreErr)
			}
			if err != nil || replayOutcome != idempotency.OutcomeReplayed || replayed.ID != res1.ID {
				t.Fatalf("replay at available=0 failed: res=%+v outcome=%q err=%v", replayed, replayOutcome, err)
			}

			for _, mismatchReq := range []stock.ReserveRequest{
				{OrderID: req1.OrderID, SKU: tc.sku, Quantity: 2, Key: req1.Key},
				{OrderID: uuid.NewV7(), SKU: tc.sku, Quantity: 1, Key: req1.Key},
				{OrderID: req1.OrderID, SKU: "NONEXISTENT-SKU", Quantity: 1, Key: req1.Key},
			} {
				if _, _, err := store.Reserve(ctx, actor1, mismatchReq); !errors.Is(err, idempotency.ErrMismatch) {
					t.Fatalf("mismatch replay %+v returned %v, want ErrMismatch", mismatchReq, err)
				}
			}

			mu.Lock()
			denied[res1.ID] = true
			mu.Unlock()
			changedReq := stock.ReserveRequest{OrderID: req1.OrderID, SKU: tc.sku, Quantity: 2, Key: req1.Key}
			if _, _, err := store.Reserve(ctx, actor1, changedReq); !errors.Is(err, stock.ErrForbidden) {
				t.Fatalf("revoked replay returned %v, want ErrForbidden before ErrMismatch", err)
			}
			mu.Lock()
			delete(denied, res1.ID)
			mu.Unlock()

			missingReq := stock.ReserveRequest{OrderID: uuid.NewV7(), SKU: "NONEXISTENT-SKU", Quantity: 1, Key: uuid.NewV7()}
			if _, _, err := store.Reserve(ctx, actor1, missingReq); !errors.Is(err, stock.ErrUnavailable) {
				t.Fatalf("fresh missing SKU returned %v, want ErrUnavailable", err)
			}
			w.assertConservation(t, tenant, tc.sku, 1, 0)
		})
	}
}

func (w *warehouse) testReserveTxCallerManagedTxOnUnavailable(t *testing.T) {
	ctx := t.Context()
	tenant := uuid.NewV7()
	actor := stock.Actor{TenantID: tenant, PrincipalID: uuid.NewV7()}
	w.seed(t, tenant, "SKU-KEEP", 1)
	w.seed(t, tenant, "SKU-ZERO", 0)

	tx, err := w.rrApp.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = postgres.Rollback(ctx, tx) }()

	keepReq := stock.ReserveRequest{OrderID: uuid.NewV7(), SKU: "SKU-KEEP", Quantity: 1, Key: uuid.NewV7()}
	kept, changed, err := stock.ReserveTx(ctx, tx, actor, keepReq, allowAuthorizer)
	if err != nil || !changed {
		t.Fatalf("keep ReserveTx failed: changed=%v err=%v", changed, err)
	}

	zeroReq := stock.ReserveRequest{OrderID: uuid.NewV7(), SKU: "SKU-ZERO", Quantity: 1, Key: uuid.NewV7()}
	if _, ch, err := stock.ReserveTx(ctx, tx, actor, zeroReq, allowAuthorizer); !errors.Is(err, stock.ErrUnavailable) || ch {
		t.Fatalf("zero ReserveTx = (changed=%v, err=%v), want (false, ErrUnavailable)", ch, err)
	}
	missingReq := stock.ReserveRequest{OrderID: uuid.NewV7(), SKU: "SKU-MISSING", Quantity: 1, Key: uuid.NewV7()}
	if _, ch, err := stock.ReserveTx(ctx, tx, actor, missingReq, allowAuthorizer); !errors.Is(err, stock.ErrUnavailable) || ch {
		t.Fatalf("missing ReserveTx = (changed=%v, err=%v), want (false, ErrUnavailable)", ch, err)
	}

	if err := postgres.Commit(ctx, tx); err != nil {
		t.Fatalf("caller tx commit failed after handled ErrUnavailable: %v", err)
	}
	w.assertConservation(t, tenant, "SKU-KEEP", 1, 0)
	w.assertConservation(t, tenant, "SKU-ZERO", 0, 0)

	var count int
	if err := w.admin.QueryRow(ctx, `SELECT count(*) FROM app.stock_reservation
		WHERE tenant_id = $1 AND reservation_id <> $2`, tenant, kept.ID).Scan(&count); err != nil || count != 0 {
		t.Fatalf("ghost reservations committed: count=%d err=%v", count, err)
	}

	if _, err := w.admin.Exec(ctx, "UPDATE app.stock_item SET available = 1 WHERE tenant_id = $1 AND sku = 'SKU-ZERO'", tenant); err != nil {
		t.Fatal(err)
	}
	store := stock.Store{DB: w.rrApp, Authorize: allowAuthorizer}
	created, outcome, err := store.Reserve(ctx, actor, zeroReq)
	if err != nil || outcome != idempotency.OutcomeCreated || created.ID == uuid.Nil() {
		t.Fatalf("retrying previously unavailable key after restock: res=%+v outcome=%q err=%v", created, outcome, err)
	}
	w.assertConservation(t, tenant, "SKU-ZERO", 1, 0)
}

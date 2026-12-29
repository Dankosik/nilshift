package postgres_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/budget"
)

func TestOperationBudget(t *testing.T) {
	if op := (postgres.WriteBudget{}).Operation(postgres.Observer{Message: "orders"}); op.Pool != nil || op.Message != "" || op.WriteBudget != (postgres.WriteBudget{}) {
		t.Fatalf("invalid WriteBudget.Operation returned %+v, want zero", op)
	}
	synctest.Test(t, func(t *testing.T) {
		db := postgres.DefaultWriteBudget().Operation(postgres.Observer{})
		if db.AcquireTimeout != 50*time.Millisecond || db.SlowAcquireThreshold != 10*time.Millisecond {
			t.Fatal("unexpected acquisition policy")
		}
		for _, tc := range []struct{ incoming, op, work int64 }{
			{1600, 1350, 800}, {700, 650, 100}, {601, 551, 1}, {600, 550, 0},
		} {
			ctx, cancel := context.WithTimeout(t.Context(), time.Duration(tc.incoming)*time.Millisecond)
			op, stop := db.OperationContext(ctx)
			work, release := postgres.WorkContext(op, db.CommitReserve)
			end, _ := op.Deadline()
			cutoff, _ := work.Deadline()
			if time.Until(end) != time.Duration(tc.op)*time.Millisecond || time.Until(cutoff) != time.Duration(tc.work)*time.Millisecond ||
				errors.Is(work.Err(), context.DeadlineExceeded) != (tc.work == 0) {
				t.Errorf("incoming %dms: operation %v, work %v", tc.incoming, time.Until(end), time.Until(cutoff))
			}
			release()
			stop()
			cancel()
		}
	})
}

func TestBindWriteBudget(t *testing.T) {
	b := postgres.DefaultWriteBudget()
	b.MinimumRequest = 900 * time.Millisecond
	if _, err := b.Bind(900, postgres.Observer{}); !errors.Is(err, budget.ErrTimeoutConflict) {
		t.Fatalf("no time before reserved work = %v", err)
	}
	if _, err := b.Bind(901, postgres.Observer{}); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("valid budget without pool = %v", err)
	}
	pool := new(pgxpool.Pool)
	op, err := b.Bind(901, postgres.Observer{Pool: pool, Message: "orders"})
	if err != nil || op.Pool != pool || op.Message != "orders" || op.WriteBudget != b {
		t.Fatalf("valid bind = (%+v, %v)", op, err)
	}
}

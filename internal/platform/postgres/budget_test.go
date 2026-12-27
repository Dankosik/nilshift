package postgres_test

import (
	"context"
	"errors"
	"math"
	"testing"
	"testing/synctest"
	"time"

	"example.com/backend/internal/platform/postgres"
)

func TestWriteBudget(t *testing.T) {
	b := postgres.DefaultWriteBudget()
	if b.ValidateTimeout(600) == nil || b.ValidateTimeout(601) != nil ||
		b.ValidatePortalTimeout(650) == nil || b.ValidatePortalTimeout(651) != nil ||
		b.ValidateTimeout(math.MaxInt64) == nil || b.Reserve() != 600*time.Millisecond {
		t.Fatal("incorrect owner or portal deadline")
	}
	b.CommitReserve = 551*time.Millisecond - time.Nanosecond
	if b.ValidateTimeout(601) != nil {
		t.Fatal("lost positive fractional work budget")
	}
	b.CommitReserve++
	if b.ValidateTimeout(601) == nil {
		t.Fatal("accepted empty work budget")
	}
	for _, invalid := range []func(*postgres.WriteBudget){
		func(b *postgres.WriteBudget) { b.AcquireTimeout = 0 },
		func(b *postgres.WriteBudget) { b.SlowAcquireThreshold = 0 },
		func(b *postgres.WriteBudget) { b.CommitReserve = 0 },
		func(b *postgres.WriteBudget) { b.Timeout = b.CommitReserve },
		func(b *postgres.WriteBudget) { b.Timeout = math.MaxInt64 },
		func(b *postgres.WriteBudget) { b.CommitReserve = math.MaxInt64 },
	} {
		b := postgres.DefaultWriteBudget()
		invalid(&b)
		if b.ValidateTimeout(2000) == nil {
			t.Errorf("accepted invalid profile %+v", b)
		}
	}
}

func TestOperationBudget(t *testing.T) {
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

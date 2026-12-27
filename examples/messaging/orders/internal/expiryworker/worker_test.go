package expiryworker

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/examples/messaging/orders/internal/expiry"
	"example.com/backend/internal/platform/jobs"
)

type stubRow struct {
	scan func(...any) error
}

func (r stubRow) Scan(dest ...any) error {
	return r.scan(dest...)
}

type stubTx struct {
	pgx.Tx
	exec     func(context.Context, string, ...any) (pgconn.CommandTag, error)
	queryRow func(context.Context, string, ...any) pgx.Row
}

func (s *stubTx) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	return s.exec(ctx, sql, args...)
}

func (s *stubTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	return s.queryRow(ctx, sql, args...)
}

func TestReasonErrorsImplementJobReason(t *testing.T) {
	for _, err := range []error{errFailure, errReconcile} {
		re, ok := err.(jobs.ReasonError) //nolint:errorlint // direct assertion matches jobs.directSafeReason contract
		if !ok || re.JobReason() == "" || re.JobReason() != err.Error() {
			t.Fatalf("error %v does not satisfy jobs.ReasonError cleanly", err)
		}
	}
}

func TestWorkerValidationAndNilGuards(t *testing.T) {
	var nilWorker *Worker
	zeroWorker := &Worker{}

	if err := nilWorker.ValidateWorker(); !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("nil ValidateWorker = %v, want ErrRegistry", err)
	}
	if err := zeroWorker.ValidateWorker(); !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("zero ValidateWorker = %v, want ErrRegistry", err)
	}
	if err := nilWorker.CheckPermissions(t.Context()); !errors.Is(err, jobs.ErrAccess) {
		t.Fatalf("nil CheckPermissions = %v, want ErrAccess", err)
	}
	if err := zeroWorker.CheckPermissions(t.Context()); !errors.Is(err, jobs.ErrAccess) {
		t.Fatalf("zero CheckPermissions = %v, want ErrAccess", err)
	}
	if err := zeroWorker.Work(t.Context(), &river.Job[expiry.DraftExpiryCheck]{}); !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("zero Work = %v, want ErrRegistry", err)
	}
	if err := expire(t.Context(), nil, expiry.DraftExpiryCheck{TenantID: "t", DraftID: "d", Revision: 1}); !errors.Is(err, errFailure) {
		t.Fatalf("expire(nil tx) = %v, want errFailure", err)
	}
}

func TestExpireEarlyWakeupWithoutRiverClientFailsWithoutPanic(t *testing.T) {
	future := time.Now().UTC().Add(time.Hour)
	tx := &stubTx{
		exec: func(context.Context, string, ...any) (pgconn.CommandTag, error) {
			return pgconn.NewCommandTag("UPDATE 0"), nil
		},
		queryRow: func(context.Context, string, ...any) pgx.Row {
			return stubRow{scan: func(dest ...any) error {
				status, ok := dest[0].(*string)
				if !ok {
					return errors.New("unexpected status target")
				}
				rev, ok := dest[1].(*int64)
				if !ok {
					return errors.New("unexpected rev target")
				}
				deadline, ok := dest[2].(*time.Time)
				if !ok {
					return errors.New("unexpected deadline target")
				}
				*status = "draft"
				*rev = 2
				*deadline = future
				return nil
			}}
		},
	}
	err := expire(t.Context(), tx, expiry.DraftExpiryCheck{TenantID: "t", DraftID: "d", Revision: 2})
	if !errors.Is(err, expiry.ErrSchedule) {
		t.Fatalf("expire without river client in context = %v, want ErrSchedule", err)
	}
}

func TestExpiryAssembly(t *testing.T) {
	t.Run("nil_register_rejected", func(t *testing.T) {
		if _, err := Assemble(new(pgxpool.Pool), nil, nil); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("Assemble(nil register) = %v, want ErrRegistry", err)
		}
	})

	t.Run("nil_pool_rejected", func(t *testing.T) {
		reg := func(river.Worker[expiry.DraftExpiryCheck]) *jobs.Registry { return jobs.NewRegistry() }
		if _, err := Assemble(nil, reg, nil); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("Assemble(nil pool) = %v, want ErrRegistry", err)
		}
	})
}

package command

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
)

// ReceiptChecks returns observed startup and readiness checks for
// app.request_receipt schema and runtime privileges.
func ReceiptChecks(db postgres.Observer) postgres.Checks {
	return postgres.Checks{
		Schema: observeCheck(db, "schema", func(ctx context.Context) error {
			return CheckSchema(ctx, db.Pool)
		}),
		Access: observeCheck(db, "ready", func(ctx context.Context) error {
			return CheckAccess(ctx, db.Pool)
		}),
	}
}

// WithReceipts wraps product startup and readiness checks so app.request_receipt
// schema and privileges are verified and observed before product checks run.
// Returns the zero postgres.Checks if product.Schema or product.Access is nil.
func WithReceipts(db postgres.Observer, product postgres.Checks) postgres.Checks {
	if product.Schema == nil || product.Access == nil {
		return postgres.Checks{}
	}
	return postgres.Checks{
		Schema: observeCheck(db, "schema", func(ctx context.Context) error {
			if err := CheckSchema(ctx, db.Pool); err != nil {
				return err
			}
			return product.Schema(ctx)
		}),
		Access: observeCheck(db, "ready", func(ctx context.Context) error {
			if err := CheckAccess(ctx, db.Pool); err != nil {
				return err
			}
			return product.Access(ctx)
		}),
	}
}

func observeCheck(db postgres.Observer, phase string, check func(context.Context) error) func(context.Context) error {
	return func(ctx context.Context) error {
		start := time.Now()
		err := check(ctx)
		return postgres.RequiredAccessError(ctx, db.Observe(ctx, phase, start, err))
	}
}

// CheckSchema verifies that app.request_receipt is a permanent table matching
// idempotency.ReceiptShapeSQL and ReceiptConstraintsSQL and that INSERT plans cleanly.
func CheckSchema(ctx context.Context, pool *pgxpool.Pool) error {
	const query = `SELECT EXISTS (
		SELECT FROM pg_catalog.pg_class
		WHERE oid = 'app.request_receipt'::regclass AND relkind = 'r' AND relpersistence = 'p'
	) AND ` + idempotency.ReceiptShapeSQL + ` AND ` + idempotency.ReceiptConstraintsSQL
	err := postgres.CheckAccess(ctx, pool, query)
	if err == nil {
		err = idempotency.CheckSaveSchema(ctx, pool)
	}
	return postgres.RequiredAccessError(ctx, err)
}

// CheckAccess verifies that pool targets a writable primary with SELECT and
// INSERT privileges on app.request_receipt and can execute receipt lookups.
func CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	const predicate = `has_table_privilege('app.request_receipt', 'INSERT')
		AND has_table_privilege('app.request_receipt', 'SELECT')`
	if err := postgres.CheckWriteAccess(ctx, pool, predicate); err != nil {
		return err
	}
	return idempotency.CheckLookupAccess(ctx, pool)
}

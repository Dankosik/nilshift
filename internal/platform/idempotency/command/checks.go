package command

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/schema"
	"example.com/backend/internal/platform/postgres"
)

func WithReceipts(db postgres.Observer, product postgres.Checks) postgres.Checks {
	if product.Schema == nil || product.Access == nil {
		return postgres.Checks{}
	}
	return postgres.Checks{
		Schema: func(ctx context.Context) error {
			start := time.Now()
			err := CheckSchema(ctx, db.Pool)
			if err == nil {
				err = product.Schema(ctx)
			}
			return postgres.RequiredAccessError(ctx, db.Observe(ctx, "schema", start, err))
		},
		Access: func(ctx context.Context) error {
			start := time.Now()
			err := CheckAccess(ctx, db.Pool)
			if err == nil {
				err = product.Access(ctx)
			}
			return postgres.RequiredAccessError(ctx, db.Observe(ctx, "ready", start, err))
		},
	}
}

func CheckSchema(ctx context.Context, pool *pgxpool.Pool) error {
	const query = `SELECT EXISTS (
		SELECT FROM pg_catalog.pg_class
		WHERE oid = 'app.request_receipt'::regclass AND relkind = 'r' AND relpersistence = 'p'
	) AND ` + schema.ReceiptShapeSQL + ` AND ` + schema.ReceiptConstraintsSQL
	err := postgres.CheckAccess(ctx, pool, query)
	if err == nil {
		err = idempotency.CheckSaveSchema(ctx, pool)
	}
	return postgres.RequiredAccessError(ctx, err)
}

func CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	if err := postgres.CheckWriteAccess(ctx, pool, `has_table_privilege('app.request_receipt', 'INSERT')
		AND has_table_privilege('app.request_receipt', 'SELECT')`); err != nil {
		return err
	}
	return idempotency.CheckLookupAccess(ctx, pool)
}

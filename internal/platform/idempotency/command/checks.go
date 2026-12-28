package command

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/schema"
	"example.com/backend/internal/platform/postgres"
)

func CheckSchema(ctx context.Context, pool *pgxpool.Pool) error {
	err := postgres.CheckAccess(ctx, pool, "SELECT "+schema.ReceiptShapeSQL+" AND "+schema.ReceiptConstraintsSQL)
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

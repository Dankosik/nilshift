package command

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/schema"
	"example.com/backend/internal/platform/postgres"
)

func CheckSchema(ctx context.Context, pool *pgxpool.Pool) error {
	if err := postgres.CheckAccess(ctx, pool, "SELECT "+schema.ReceiptShapeSQL+" AND "+schema.ReceiptConstraintsSQL); err != nil {
		return err
	}
	return idempotency.CheckSaveSchema(ctx, pool)
}

func CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	if err := postgres.CheckAccess(ctx, pool, `SELECT `+postgres.WritableSQL+`
		AND has_table_privilege('app.request_receipt', 'INSERT')
		AND has_table_privilege('app.request_receipt', 'SELECT')`); err != nil {
		return err
	}
	return idempotency.CheckLookupAccess(ctx, pool)
}

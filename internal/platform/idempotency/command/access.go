package command

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/schema"
	"example.com/backend/internal/platform/postgres"
)

func CheckWriterSchema(ctx context.Context, pool *pgxpool.Pool) error {
	err := postgres.CheckAccess(ctx, pool, `SELECT `+schema.ReceiptShapeSQL+` AND `+schema.ReceiptKeySQL+`
		AND NOT EXISTS (
			SELECT FROM pg_catalog.pg_attribute a
			WHERE a.attrelid = 'app.request_receipt'::regclass AND a.attnum > 0 AND NOT a.attisdropped
				AND NOT EXISTS (
					SELECT FROM pg_catalog.pg_constraint
					WHERE conrelid = a.attrelid AND conkey = ARRAY[a.attnum]
						AND contype = 'n' AND conenforced AND convalidated))`)
	if err == nil {
		err = idempotency.CheckSaveSchema(ctx, pool)
	}
	return postgres.RequiredAccessError(ctx, err)
}

func CheckWriterAccess(ctx context.Context, pool *pgxpool.Pool) error {
	if err := postgres.CheckWriteAccess(ctx, pool, `SELECT bool_and(has_column_privilege(rel, col, 'INSERT'))
		FROM (VALUES `+schema.SaveRequiredColumnsSQL+`) AS required(rel, col, kind)`); err != nil {
		return err
	}
	return idempotency.CheckLookupAccess(ctx, pool)
}

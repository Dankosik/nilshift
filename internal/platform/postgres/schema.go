package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"
)

func RequiredAccessError(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if _, connecting := errors.AsType[*pgconn.ConnectError](err); connecting {
		return err
	}
	if pg, ok := errors.AsType[*pgconn.PgError](err); ok && pg != nil {
		switch pg.Code {
		case pgerrcode.InsufficientPrivilege, pgerrcode.ReadOnlySQLTransaction, pgerrcode.InvalidColumnReference,
			pgerrcode.UndefinedColumn, pgerrcode.UndefinedObject, pgerrcode.UndefinedFunction,
			pgerrcode.UndefinedTable, pgerrcode.InvalidSchemaName, pgerrcode.DatatypeMismatch:
			return ErrTarget
		}
	}
	return err
}

const ReceiptShapeSQL = `(
    SELECT array_agg(attname || ' ' || atttypid::regtype ORDER BY attnum) = ARRAY[
        'tenant_id uuid', 'principal_id uuid', 'operation text', 'idempotency_key uuid', 'comparison_version bigint',
        'intent jsonb', 'response_version bigint', 'http_status bigint', 'response jsonb', 'accepted_at timestamp with time zone']
        AND bool_and(attnotnull AND CASE WHEN attname = 'accepted_at'
            THEN pg_get_expr(adbin, adrelid) IS NOT DISTINCT FROM 'clock_timestamp()'
            ELSE NOT atthasdef END)
    FROM pg_catalog.pg_attribute
    LEFT JOIN pg_catalog.pg_attrdef ON adrelid = attrelid AND adnum = attnum
    WHERE attrelid = 'app.request_receipt'::regclass AND attnum > 0 AND NOT attisdropped
) IS TRUE`

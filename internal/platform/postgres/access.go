package postgres

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	PrimarySQL             = `NOT pg_is_in_recovery()`
	transactionWritableSQL = `NOT current_setting('transaction_read_only')::boolean`
	WritableSQL            = `(` + PrimarySQL + ` AND ` + transactionWritableSQL + `)`
)

func CheckPredicate(ctx context.Context, pool *pgxpool.Pool, query string, args ...any) error {
	if pool == nil {
		return ErrTarget
	}
	var ok bool
	if err := pool.QueryRow(ctx, query, args...).Scan(&ok); err != nil {
		return err
	}
	if !ok {
		return ErrTarget
	}
	return nil
}

func CheckAccess(ctx context.Context, pool *pgxpool.Pool, query string, args ...any) error {
	if pool == nil {
		return ErrTarget
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	err := CheckPredicate(ctx, pool, query, args...)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	return err
}

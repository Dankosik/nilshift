package postgres

import (
	"context"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	PrimarySQL             = `NOT pg_is_in_recovery()`
	transactionWritableSQL = `NOT current_setting('transaction_read_only')::boolean`
	WritableSQL            = `(` + PrimarySQL + ` AND ` + transactionWritableSQL + `)`
)

type TableAccess struct {
	Table  string
	Select bool
	Insert bool
	Update []string
}

func (a TableAccess) Valid() bool {
	return a.Table != "" && strings.TrimSpace(a.Table) == a.Table &&
		(a.Select || a.Insert || len(a.Update) != 0) &&
		!slices.ContainsFunc(a.Update, func(col string) bool { return col == "" || strings.TrimSpace(col) != col })
}

func (a TableAccess) CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	if !a.Valid() {
		return ErrTarget
	}
	observer := Observer{Pool: pool, Message: "table access"}
	return observer.CheckAccess(ctx, "table_access", `SELECT
		(NOT $2::boolean OR has_table_privilege($1::regclass,'SELECT'))
		AND (NOT $3::boolean OR has_table_privilege($1::regclass,'INSERT'))
		AND NOT EXISTS (SELECT FROM unnest($4::text[]) col
			WHERE has_column_privilege($1::regclass,col,'UPDATE') IS NOT TRUE)`,
		a.Table, a.Select, a.Insert, a.Update)
}

func CheckWriteAccess(ctx context.Context, pool *pgxpool.Pool, predicate string, args ...any) error {
	return CheckAccess(ctx, pool, "SELECT "+WritableSQL+" AND ("+predicate+")", args...)
}

func CheckPrimaryAccess(ctx context.Context, pool *pgxpool.Pool, predicate string, args ...any) error {
	return CheckAccess(ctx, pool, "SELECT "+PrimarySQL+" AND ("+predicate+")", args...)
}

func CheckAccess(ctx context.Context, pool *pgxpool.Pool, query string, args ...any) error {
	if pool == nil {
		return ErrTarget
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	var ok bool
	err := pool.QueryRow(ctx, query, args...).Scan(&ok)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	if err != nil {
		return err
	}
	if !ok {
		return ErrTarget
	}
	return nil
}

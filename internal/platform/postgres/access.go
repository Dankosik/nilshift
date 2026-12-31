package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/internal/tablecheck"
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
	if !tablecheck.ValidNames(a.Table) {
		return false
	}
	if len(a.Update) != 0 {
		return tablecheck.ValidNames(a.Update...)
	}
	return a.Select || a.Insert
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

func CheckInsertColumns(ctx context.Context, pool *pgxpool.Pool, table string, columns ...string) error {
	if !tablecheck.ValidInsertColumns(table, columns) {
		return ErrTarget
	}
	return RequiredAccessError(ctx, CheckAccess(ctx, pool, tablecheck.InsertColumnsSQL, table, columns))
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

func IsInsufficientPrivilege(err error) bool {
	pg, _ := errors.AsType[*pgconn.PgError](err)
	return pg != nil && pg.Code == pgerrcode.InsufficientPrivilege
}

func IsAccessDenied(err error) bool {
	if errors.Is(err, ErrTarget) {
		return true
	}
	_, connecting := errors.AsType[*pgconn.ConnectError](err)
	return !connecting && IsInsufficientPrivilege(err)
}

func RequiredAccessError(ctx context.Context, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	if IsRequiredAccessFailure(err) {
		return ErrTarget
	}
	return err
}

func IsRequiredAccessFailure(err error) bool {
	if errors.Is(err, ErrTarget) {
		return true
	}
	if _, connecting := errors.AsType[*pgconn.ConnectError](err); connecting {
		return false
	}
	pg, _ := errors.AsType[*pgconn.PgError](err)
	if pg == nil {
		return false
	}
	switch pg.Code {
	case pgerrcode.InsufficientPrivilege, pgerrcode.ReadOnlySQLTransaction, pgerrcode.InvalidColumnReference,
		pgerrcode.UndefinedColumn, pgerrcode.UndefinedObject, pgerrcode.UndefinedFunction,
		pgerrcode.UndefinedTable, pgerrcode.InvalidSchemaName, pgerrcode.DatatypeMismatch:
		return true
	default:
		return false
	}
}

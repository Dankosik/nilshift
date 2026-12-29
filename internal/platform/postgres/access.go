package postgres

import (
	"context"
	"errors"
	"strings"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"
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
	validName := func(name string) bool { return name != "" && strings.TrimSpace(name) == name }
	if !validName(a.Table) {
		return false
	}
	for _, column := range a.Update {
		if !validName(column) {
			return false
		}
	}
	return a.Select || a.Insert || len(a.Update) > 0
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

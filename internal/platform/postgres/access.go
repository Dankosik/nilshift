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
	// PrimarySQL is a SQL predicate true only on a non-recovery primary server.
	PrimarySQL             = `NOT pg_is_in_recovery()`
	transactionWritableSQL = `NOT current_setting('transaction_read_only')::boolean`
	// WritableSQL is a SQL predicate true only on a writable primary session.
	WritableSQL = `(` + PrimarySQL + ` AND ` + transactionWritableSQL + `)`
)

// TableAccess declares required SELECT, INSERT, and per-column UPDATE
// privileges on a single table.
type TableAccess struct {
	// Table is the unqualified table name in search_path.
	Table string
	// Select requires table-level SELECT privilege.
	Select bool
	// Insert requires table-level INSERT privilege.
	Insert bool
	// Update lists columns that must each grant UPDATE privilege.
	Update []string
}

// Valid reports whether Table and Update contain valid SQL identifiers and at
// least one privilege (Select, Insert, or Update) is requested.
func (a TableAccess) Valid() bool {
	if !tablecheck.ValidNames(a.Table) {
		return false
	}
	if len(a.Update) != 0 {
		return tablecheck.ValidNames(a.Update...)
	}
	return a.Select || a.Insert
}

// CheckAccess verifies that pool holds every privilege declared in a, returning
// ErrTarget when a is invalid or any requested privilege is missing.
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

// CheckInsertColumns verifies that table exists, every listed column is a
// unique writable column (not generated or GENERATED ALWAYS identity), and all
// other non-dropped columns are nullable, defaulted, or identity columns so an
// INSERT naming only columns remains compatible with the live schema.
func CheckInsertColumns(ctx context.Context, pool *pgxpool.Pool, table string, columns ...string) error {
	if !tablecheck.ValidInsertColumns(table, columns) {
		return ErrTarget
	}
	return RequiredAccessError(ctx, CheckAccess(ctx, pool, tablecheck.InsertColumnsSQL, table, columns))
}

// CheckWriteAccess verifies WritableSQL and predicate against pool, returning
// ErrTarget when the predicate evaluates to false or pool is nil.
func CheckWriteAccess(ctx context.Context, pool *pgxpool.Pool, predicate string, args ...any) error {
	return CheckAccess(ctx, pool, "SELECT "+WritableSQL+" AND ("+predicate+")", args...)
}

// CheckPrimaryAccess verifies PrimarySQL and predicate against pool, returning
// ErrTarget when the predicate evaluates to false or pool is nil.
func CheckPrimaryAccess(ctx context.Context, pool *pgxpool.Pool, predicate string, args ...any) error {
	return CheckAccess(ctx, pool, "SELECT "+PrimarySQL+" AND ("+predicate+")", args...)
}

// CheckAccess executes a boolean SQL query against pool, returning ErrTarget
// when pool is nil or the query evaluates to false.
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

// IsInsufficientPrivilege reports whether err carries PostgreSQL SQLSTATE 42501.
func IsInsufficientPrivilege(err error) bool {
	pg, _ := errors.AsType[*pgconn.PgError](err)
	return pg != nil && pg.Code == pgerrcode.InsufficientPrivilege
}

// IsAccessDenied reports whether err is ErrTarget or a post-connect
// insufficient-privilege error.
func IsAccessDenied(err error) bool {
	if errors.Is(err, ErrTarget) {
		return true
	}
	_, connecting := errors.AsType[*pgconn.ConnectError](err)
	return !connecting && IsInsufficientPrivilege(err)
}

// RequiredAccessError returns ctx.Err() if ctx expired, ErrTarget if err is a
// schema or privilege mismatch reported by IsRequiredAccessFailure, or err unchanged.
func RequiredAccessError(ctx context.Context, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	if IsRequiredAccessFailure(err) {
		return ErrTarget
	}
	return err
}

// IsRequiredAccessFailure reports whether err indicates a target, privilege,
// read-only transaction, or missing schema object/column/type mismatch rather
// than a transient connection failure.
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

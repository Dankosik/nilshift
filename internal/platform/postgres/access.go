package postgres

import (
	"context"
	"errors"
	"slices"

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

	tableAccessSQL = `SELECT
		` + PrimarySQL + `
		AND (NOT $2::boolean OR ` + transactionWritableSQL + `)
		AND (NOT $3::boolean OR has_table_privilege($1::regclass,'SELECT'))
		AND NOT EXISTS (SELECT FROM unnest($4::text[]) col
			WHERE has_column_privilege($1::regclass,col,'SELECT') IS NOT TRUE)
		AND (NOT $5::boolean OR has_table_privilege($1::regclass,'INSERT'))
		AND NOT EXISTS (SELECT FROM unnest($6::text[]) col
			WHERE has_column_privilege($1::regclass,col,'INSERT') IS NOT TRUE)
		AND NOT EXISTS (SELECT FROM unnest($7::text[]) col
			WHERE has_column_privilege($1::regclass,col,'UPDATE') IS NOT TRUE)`
)

// TableAccess declares required table-level or per-column SELECT, INSERT, and
// per-column UPDATE privileges on a single table.
type TableAccess struct {
	// Table is the schema-qualified or search_path-resolved table name.
	Table string
	// Select requires table-level SELECT privilege. Mutually exclusive with
	// SelectColumns.
	Select bool
	// SelectColumns lists columns that must each grant SELECT privilege.
	// Mutually exclusive with Select.
	SelectColumns []string
	// Insert requires table-level INSERT privilege. Mutually exclusive with
	// InsertColumns.
	Insert bool
	// InsertColumns lists columns that must each grant INSERT privilege.
	// Mutually exclusive with Insert.
	InsertColumns []string
	// Update lists columns that must each grant UPDATE privilege.
	Update []string
}

func validColumns(columns []string) bool {
	if len(columns) == 0 {
		return true
	}
	if !tablecheck.ValidNames(columns...) {
		return false
	}
	for i, column := range columns {
		if slices.Contains(columns[:i], column) {
			return false
		}
	}
	return true
}

// Valid reports whether Table and all declared column lists contain valid,
// unique SQL identifiers, table-level flags do not conflict with column lists,
// and at least one privilege is requested.
func (a TableAccess) Valid() bool {
	if !tablecheck.ValidNames(a.Table) {
		return false
	}
	if (a.Select && len(a.SelectColumns) != 0) || (a.Insert && len(a.InsertColumns) != 0) {
		return false
	}
	if !validColumns(a.SelectColumns) || !validColumns(a.InsertColumns) || !validColumns(a.Update) {
		return false
	}
	return a.Select || len(a.SelectColumns) != 0 || a.Insert || len(a.InsertColumns) != 0 || len(a.Update) != 0
}

// CheckAccess verifies that pool targets a primary server (and a writable
// session when any INSERT or UPDATE privilege is declared) and holds every
// privilege declared in a, returning ErrTarget when a is invalid, pool is nil,
// or any required target or privilege check fails.
func (a TableAccess) CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	if !a.Valid() {
		return ErrTarget
	}
	requiresWrite := a.Insert || len(a.InsertColumns) != 0 || len(a.Update) != 0
	observer := Observer{Pool: pool, Message: "table access"}
	err := observer.CheckAccess(ctx, phaseTableAccess, tableAccessSQL,
		a.Table, requiresWrite, a.Select, a.SelectColumns, a.Insert, a.InsertColumns, a.Update)
	return RequiredAccessError(ctx, err)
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
	pg, ok := asPgError(err)
	return ok && pg.Code == pgerrcode.InsufficientPrivilege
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
	pg, ok := asPgError(err)
	if !ok {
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

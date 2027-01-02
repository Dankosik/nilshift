package migrate

import (
	"cmp"
	"context"
	"database/sql"
	"fmt"
	"slices"

	"example.com/backend/internal/platform/internal/tablecheck"
)

const (
	indexCheckName     = "app_indexes"
	roleCheckName      = "runtime_roles"
	validAppIndexesSQL = `SELECT NOT EXISTS (
		SELECT 1
		FROM pg_catalog.pg_index i
		JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid
		JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = 'app' AND NOT i.indisvalid
	)`
	runtimeRolesCheckSQL = `WITH declared AS (
		SELECT to_regrole(current_database() || '_' || role) AS login, false AS is_migrator
		FROM unnest($1::text[]) AS role
	)
	SELECT count(*) = cardinality($1::text[]) AND bool_and(` + tablecheck.RoleScopeSQL + `)
	FROM declared
	JOIN pg_catalog.pg_roles r ON r.oid = login
	JOIN pg_catalog.pg_database d ON d.datname = current_database()`
)

// Check defines a read-only SQL postcondition verified after migrations apply.
// SQL must return exactly one row with a single boolean column equal to true.
type Check struct {
	// Name uniquely identifies the check (lowercase dot-separated segments).
	Name string
	// SQL is the read-only verification query.
	SQL string
	// Requires names a role suffix that must appear in Options.Roles when non-empty.
	Requires string
	args     []any
}

func (c Check) isZero() bool {
	return c.Name == "" && c.SQL == "" && c.Requires == "" && len(c.args) == 0
}

func (c Check) sameStaticCheck(other Check) bool {
	return len(c.args) == 0 && len(other.args) == 0 &&
		c.Name == other.Name && c.Requires == other.Requires && c.SQL == other.SQL
}

func (c Check) failure(cause string) error {
	return postconditionError{source: c.Name, cause: cause}
}

type postconditionError struct {
	source string
	cause  string
}

func (e postconditionError) Error() string {
	return fmt.Sprintf("%s: %s: %s", e.source, e.cause, ErrPostconditions)
}

func (postconditionError) Unwrap() error {
	return ErrPostconditions
}

func runtimeRolesCheck(roles []string) Check {
	return Check{
		Name: roleCheckName,
		SQL:  runtimeRolesCheckSQL,
		args: []any{slices.Clone(roles)},
	}
}

func checkValidIndexes(ctx context.Context, db *sql.DB) error {
	check := Check{Name: indexCheckName}
	var valid bool
	if err := db.QueryRowContext(ctx, validAppIndexesSQL).Scan(&valid); err != nil {
		return cmp.Or(ctx.Err(), withSQLState(check.failure("query failed"), err))
	}
	if !valid {
		return cmp.Or(ctx.Err(), check.failure("invalid index in app schema"))
	}
	return nil
}

func verifyPostconditions(ctx context.Context, db *sql.DB, checks []Check) (err error) {
	if err := checkValidIndexes(ctx, db); err != nil {
		return err
	}
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return cmp.Or(ctx.Err(), errSession)
	}
	defer rollback(tx, &err)

	for _, check := range checks {
		if err := check.verify(ctx, tx); err != nil {
			return cmp.Or(ctx.Err(), err)
		}
	}
	return ctx.Err()
}

func (c Check) verify(ctx context.Context, tx *sql.Tx) error {
	rows, err := tx.QueryContext(ctx, c.SQL, c.args...)
	if err != nil {
		return withSQLState(c.failure("query failed"), err)
	}
	defer func() { _ = rows.Close() }()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return withSQLState(c.failure("query failed"), err)
		}
		return c.failure("no rows")
	}
	var value any
	if rows.Scan(&value) != nil {
		return c.failure("expected one column")
	}
	if value != true {
		return c.failure("expected true")
	}
	if rows.Next() || rows.NextResultSet() {
		return c.failure("unexpected additional results")
	}
	if err := rows.Err(); err != nil {
		return withSQLState(c.failure("read results"), err)
	}
	return nil
}

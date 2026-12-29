package migrate

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"

	"example.com/backend/internal/platform/postgres"
)

const indexCheckName = "app_indexes"

func checkValidIndexes(ctx context.Context, db *sql.DB) error {
	check := Check{Name: indexCheckName}
	var valid bool
	err := db.QueryRowContext(ctx, `SELECT NOT EXISTS (
		SELECT 1 FROM pg_catalog.pg_index i
		JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid
		JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = 'app' AND NOT i.indisvalid
	)`).Scan(&valid)
	if err != nil {
		return cmp.Or(ctx.Err(), withSQLState(check.failure("query failed"), err))
	}
	if !valid {
		return cmp.Or(ctx.Err(), check.failure("invalid index in app schema"))
	}
	return nil
}

type Check struct {
	Name     string
	SQL      string
	Requires string
	args     []any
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

func (p Check) failure(cause string) error {
	return postconditionError{source: p.Name, cause: cause}
}

func (o Options) verifyQueries() []Check {
	checks := []Check{{
		Name: "runtime_roles",
		SQL: `WITH declared AS (
			SELECT to_regrole(current_database() || '_' || role) AS login, false AS is_migrator
			FROM unnest($1::text[]) AS role
		)
		SELECT count(*) = cardinality($1::text[]) AND bool_and(` + postgres.RoleScopeSQL + `)
		FROM declared JOIN pg_catalog.pg_roles r ON r.oid = login
		JOIN pg_catalog.pg_database d ON d.datname = current_database()`,
		args: []any{slices.Clone(o.Roles)},
	}}
	add := func(source, query string) {
		if q := strings.TrimSpace(query); q != "" {
			checks = append(checks, Check{Name: source, SQL: q})
		}
	}
	add("Base.VerifySQL", o.Base.VerifySQL)
	for i, input := range o.Extra {
		add(fmt.Sprintf("Extra[%d].VerifySQL", i), input.VerifySQL)
	}
	return append(checks, o.Checks...)
}

func verifyPostconditions(ctx context.Context, db *sql.DB, checks []Check) (err error) {
	if err := checkValidIndexes(ctx, db); err != nil {
		return err
	}
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return cmp.Or(ctx.Err(), errSession)
	}
	defer func() {
		if e := tx.Rollback(); e != nil && !errors.Is(e, sql.ErrTxDone) {
			err = errors.Join(err, errSession)
		}
	}()
	for _, check := range checks {
		if err := check.verify(ctx, tx); err != nil {
			return cmp.Or(ctx.Err(), err)
		}
	}
	return ctx.Err()
}

func (p Check) verify(ctx context.Context, tx *sql.Tx) error {
	rows, err := tx.QueryContext(ctx, p.SQL, p.args...)
	if err != nil {
		return withSQLState(p.failure("query failed"), err)
	}
	defer func() { _ = rows.Close() }()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return withSQLState(p.failure("query failed"), err)
		}
		return p.failure("no rows")
	}
	var value any
	if rows.Scan(&value) != nil {
		return p.failure("expected one column")
	}
	if value != true {
		return p.failure("expected true")
	}
	if rows.Next() || rows.NextResultSet() {
		return p.failure("unexpected additional results")
	}
	if err := cmp.Or(rows.Close(), rows.Err()); err != nil {
		return withSQLState(p.failure("read results"), err)
	}
	return nil
}

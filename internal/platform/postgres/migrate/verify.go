package migrate

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
)

func checkValidIndexes(ctx context.Context, db *sql.DB) error {
	var valid bool
	err := db.QueryRowContext(ctx, `SELECT NOT EXISTS (
		SELECT 1 FROM pg_catalog.pg_index i
		JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid
		JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = 'app' AND NOT i.indisvalid
	)`).Scan(&valid)
	if err != nil {
		return cmp.Or(ctx.Err(), withSQLState(fmt.Errorf("query app index validity: %w", ErrPostconditions), err))
	}
	if !valid {
		return cmp.Or(ctx.Err(), fmt.Errorf("invalid index in app schema: %w", ErrPostconditions))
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
			SELECT to_regrole(current_database() || '_' || role) AS login
			FROM unnest($1::text[]) AS role
		)
		SELECT count(*) = cardinality($1::text[]) AND bool_and(CASE WHEN login IS NULL THEN false ELSE
			has_schema_privilege(login, 'app', 'USAGE')
			AND NOT has_schema_privilege(login, 'app', 'CREATE')
			AND NOT has_schema_privilege(login, 'migrations', 'USAGE,CREATE')
			AND rolcanlogin
			AND NOT (rolsuper OR rolcreatedb OR rolcreaterole OR rolreplication OR rolbypassrls)
			AND NOT has_database_privilege(login, current_database(), 'CREATE,TEMPORARY')
			AND NOT EXISTS (SELECT FROM pg_catalog.pg_auth_members WHERE member = login)
		END)
		FROM declared LEFT JOIN pg_catalog.pg_roles ON oid = login`,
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

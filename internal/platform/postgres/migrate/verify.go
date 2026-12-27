package migrate

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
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
		return cmp.Or(ctx.Err(), fmt.Errorf("query app index validity: %w", ErrPostconditions))
	}
	if !valid {
		return cmp.Or(ctx.Err(), fmt.Errorf("invalid index in app schema: %w", ErrPostconditions))
	}
	return nil
}

type postcondition struct {
	source string
	query  string
}

type postconditionError struct {
	source string
	cause  string
}

func (e postconditionError) Error() string {
	return fmt.Sprintf("%s: %s: %s", e.source, e.cause, ErrPostconditions)
}

func (e postconditionError) Unwrap() error {
	return ErrPostconditions
}

func (p postcondition) failure(cause string) error {
	return postconditionError{source: p.source, cause: cause}
}

func (o Options) verifyQueries() []postcondition {
	var checks []postcondition
	add := func(source, query string) {
		if q := strings.TrimSpace(query); q != "" {
			checks = append(checks, postcondition{source, q})
		}
	}
	add("Base.VerifySQL", o.Base.VerifySQL)
	for i, input := range o.Extra {
		add(fmt.Sprintf("Extra[%d].VerifySQL", i), input.VerifySQL)
	}
	for i, query := range o.SchemaVerifySQL {
		add(fmt.Sprintf("SchemaVerifySQL[%d]", i), query)
	}
	return checks
}

func verifyPostconditions(ctx context.Context, db *sql.DB, checks []postcondition) (err error) {
	if err := checkValidIndexes(ctx, db); err != nil {
		return err
	}
	if len(checks) == 0 {
		return ctx.Err()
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

func (p postcondition) verify(ctx context.Context, tx *sql.Tx) error {
	rows, err := tx.QueryContext(ctx, p.query)
	if err != nil {
		return p.failure("query failed")
	}
	defer func() { _ = rows.Close() }()
	if !rows.Next() {
		if rows.Err() != nil {
			return p.failure("query failed")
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
	if rows.Close() != nil || rows.Err() != nil {
		return p.failure("read results")
	}
	return nil
}

package migrate

import (
	"slices"

	"example.com/backend/internal/platform/internal/tablecheck"
	"example.com/backend/internal/platform/postgres"
)

// TablePrivileges returns a postcondition Check verifying that app.<table> is
// owned by the migrator and grants exactly the privileges declared in access to
// owner_<role>, with no extra table, column, grantable, or cross-role grants.
// Invalid arguments return an incomplete Check rejected by Options.Plan and Run
// with ErrSources.
func TablePrivileges(role string, access postgres.TableAccess) Check {
	name := access.Table + "." + role + "_privileges"
	if !tablecheck.ValidNames(role) || !access.Valid() {
		return Check{Name: name, Requires: role}
	}
	return Check{
		Name:     name,
		Requires: role,
		SQL:      tablePrivilegesSQL,
		args: []any{
			access.Table,
			role,
			access.Select,
			slices.Clone(access.SelectColumns),
			access.Insert,
			slices.Clone(access.InsertColumns),
			slices.Clone(access.Update),
		},
	}
}

// RequiredColumn returns a postcondition Check verifying that table has a
// non-dropped column of PostgreSQL type typ with a validated NOT NULL constraint.
// Invalid arguments return an incomplete Check rejected by Options.Plan and Run
// with ErrSources.
func RequiredColumn(table, column, typ string) Check {
	name := table + "." + column + ".required"
	if !tablecheck.ValidNames(table, column, typ) {
		return Check{Name: name}
	}
	return Check{
		Name: name,
		SQL:  requiredColumnSQL,
		args: []any{table, column, typ},
	}
}

// InsertColumns returns a postcondition Check verifying that every listed
// column is writable on table and all unlisted columns are nullable, defaulted,
// or identity columns. Invalid arguments return an incomplete Check rejected by
// Options.Plan and Run with ErrSources.
func InsertColumns(table string, columns ...string) Check {
	name := table + ".insert_columns"
	if !tablecheck.ValidInsertColumns(table, columns) {
		return Check{Name: name}
	}
	return Check{
		Name: name,
		SQL:  tablecheck.InsertColumnsSQL,
		args: []any{table, slices.Clone(columns)},
	}
}

// PrimaryKey returns a postcondition Check verifying that table has a
// validated, enforced, non-deferrable primary key matching columns in order.
// Invalid arguments return an incomplete Check rejected by Options.Plan and Run
// with ErrSources.
func PrimaryKey(table string, columns ...string) Check {
	name := table + ".primary_key"
	if !tablecheck.ValidNames(table) || !validUniqueColumns(columns) {
		return Check{Name: name}
	}
	return Check{
		Name: name,
		SQL:  primaryKeySQL,
		args: []any{table, slices.Clone(columns)},
	}
}

func validUniqueColumns(columns []string) bool {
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

const tablePrivilegesSQL = `WITH target AS (
    SELECT c.oid AS relation, c.relowner, c.relacl,
        (current_database() || '_' || $2::text)::regrole AS login,
        $3::boolean AS can_select,
        coalesce($4::text[], '{}') AS select_columns,
        $5::boolean AS can_insert,
        coalesce($6::text[], '{}') AS insert_columns,
        coalesce($7::text[], '{}') AS update_columns
    FROM pg_catalog.pg_class c
    WHERE c.oid = $1::regclass
        AND c.relnamespace = 'app'::regnamespace
        AND ` + tablecheck.OwnedSQL + `
), columns AS (
    SELECT attnum, attname, attacl
    FROM pg_catalog.pg_attribute
    WHERE attrelid = $1::regclass AND attnum > 0 AND NOT attisdropped
)
SELECT NOT EXISTS (
        SELECT FROM aclexplode(relacl)
        WHERE grantee <> relowner AND (grantee <> login OR is_grantable)
    )
    AND NOT EXISTS (
        SELECT FROM columns, aclexplode(attacl)
        WHERE grantee <> login OR is_grantable
    )
    AND NOT has_table_privilege(login, relation, 'UPDATE,DELETE,TRUNCATE,TRIGGER,MAINTAIN,REFERENCES')
    AND NOT has_any_column_privilege(login, relation, 'REFERENCES')
    AND has_table_privilege(login, relation, 'SELECT') = can_select
    AND has_table_privilege(login, relation, 'INSERT') = can_insert
    AND ARRAY(SELECT attname::text FROM columns) @> select_columns
    AND ARRAY(SELECT attname::text FROM columns) @> insert_columns
    AND ARRAY(SELECT attname::text FROM columns) @> update_columns
    AND NOT EXISTS (
        SELECT FROM columns
        WHERE has_column_privilege(login, relation, attnum, 'SELECT') <> (can_select OR attname = ANY(select_columns))
           OR has_column_privilege(login, relation, attnum, 'INSERT') <> (can_insert OR attname = ANY(insert_columns))
           OR has_column_privilege(login, relation, attnum, 'UPDATE') <> (attname = ANY(update_columns))
    )
FROM target`

const requiredColumnSQL = `SELECT EXISTS (
    SELECT FROM pg_catalog.pg_attribute
    WHERE attrelid = $1::regclass
        AND attname = $2
        AND atttypid = $3::regtype
        AND attnum > 0
        AND NOT attisdropped
        AND attnotnull
        AND ` + ValidatedNotNullSQL + `
)`

const primaryKeySQL = `SELECT EXISTS (
    SELECT FROM pg_catalog.pg_constraint c
    WHERE conrelid = $1::regclass
        AND contype = 'p'
        AND convalidated
        AND conenforced
        AND NOT condeferrable
        AND ARRAY(
            SELECT attname::text
            FROM unnest(c.conkey) WITH ORDINALITY AS k(num, pos)
            JOIN pg_catalog.pg_attribute ON attrelid = c.conrelid AND attnum = k.num
            ORDER BY k.pos
        ) = $2::text[]
)`

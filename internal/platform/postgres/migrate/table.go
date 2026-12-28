package migrate

import (
	"slices"
	"strings"

	"example.com/backend/internal/platform/postgres"
)

func TablePrivileges(role string, access postgres.TableAccess) Check {
	name := access.Table + "." + role + "_privileges"
	if role == "" || !access.Valid() {
		return Check{Name: name, Requires: role}
	}
	return Check{
		Name: name, Requires: role,
		args: []any{access.Table, role, access.Select, access.Insert, slices.Clone(access.Update)},
		SQL: `WITH target AS (
    SELECT (current_database() || '_' || $2::text)::regrole AS login, oid AS relation, relowner, relacl
    FROM pg_catalog.pg_class WHERE oid=$1::regclass AND relnamespace='app'::regnamespace
        AND relkind='r' AND relpersistence='p' AND NOT relrowsecurity
        AND relowner=(current_database() || '_migrator')::regrole
), columns AS (
    SELECT attnum, attname, attacl FROM pg_catalog.pg_attribute
    WHERE attrelid=$1::regclass AND attnum>0 AND NOT attisdropped
)
SELECT NOT EXISTS (SELECT FROM aclexplode(relacl) WHERE grantee<>relowner AND (grantee<>login OR is_grantable))
    AND NOT EXISTS (SELECT FROM columns, aclexplode(attacl) WHERE grantee<>login OR is_grantable)
    AND NOT has_table_privilege(login,relation,'UPDATE,DELETE,TRUNCATE,TRIGGER,MAINTAIN,REFERENCES')
    AND NOT has_any_column_privilege(login,relation,'REFERENCES')
    AND has_table_privilege(login,relation,'SELECT')=$3::boolean
    AND has_table_privilege(login,relation,'INSERT')=$4::boolean
    AND NOT EXISTS (SELECT FROM unnest($5::text[]) col WHERE NOT EXISTS (SELECT FROM columns WHERE attname=col))
    AND NOT EXISTS (SELECT FROM columns WHERE
        has_column_privilege(login,relation,attnum,'SELECT')<>$3::boolean
        OR has_column_privilege(login,relation,attnum,'INSERT')<>$4::boolean
        OR has_column_privilege(login,relation,attnum,'UPDATE')<>(attname=ANY(coalesce($5::text[],'{}'))))
FROM target`,
	}
}

func RequiredColumn(table, column, typ string) Check {
	name := table + "." + column + ".required"
	if strings.TrimSpace(table) == "" || strings.TrimSpace(column) == "" || strings.TrimSpace(typ) == "" {
		return Check{Name: name}
	}
	return Check{
		Name: name,
		args: []any{table, column, typ},
		SQL: `SELECT EXISTS (
 SELECT FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_constraint c
 ON c.conrelid=a.attrelid AND c.conkey=ARRAY[a.attnum]
 WHERE a.attrelid=$1::regclass AND a.attname=$2 AND a.atttypid=$3::regtype
 AND a.attnum>0 AND NOT a.attisdropped AND a.attnotnull
 AND c.contype='n' AND c.convalidated AND c.conenforced)`,
	}
}

func PrimaryKey(table string, columns ...string) Check {
	name := table + ".primary_key"
	if strings.TrimSpace(table) == "" || len(columns) == 0 ||
		slices.ContainsFunc(columns, func(col string) bool { return col == "" || strings.TrimSpace(col) != col }) {
		return Check{Name: name}
	}
	return Check{
		Name: name,
		args: []any{table, slices.Clone(columns)},
		SQL: `SELECT EXISTS (
 SELECT FROM pg_catalog.pg_constraint c
 WHERE conrelid=$1::regclass AND contype='p' AND convalidated AND conenforced AND NOT condeferrable
 AND ARRAY(SELECT attname::text FROM unnest(c.conkey) WITH ORDINALITY AS k(num,pos)
 JOIN pg_catalog.pg_attribute ON attrelid=c.conrelid AND attnum=num ORDER BY pos)=$2::text[])`,
	}
}

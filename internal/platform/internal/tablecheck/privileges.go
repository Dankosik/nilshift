package tablecheck

import "strings"

const RoleScopeSQL = `r.rolcanlogin AND NOT (r.rolsuper OR r.rolcreatedb OR r.rolcreaterole OR r.rolreplication OR r.rolbypassrls)
	AND NOT EXISTS (SELECT FROM pg_catalog.pg_auth_members m WHERE m.member = r.oid)
	AND d.datdba <> r.oid AND NOT has_database_privilege(r.oid, d.oid, 'CREATE,TEMPORARY')
	AND (is_migrator OR NOT EXISTS (SELECT FROM pg_catalog.pg_shdepend dep
		WHERE dep.dbid = d.oid AND dep.refclassid = 'pg_catalog.pg_authid'::regclass
		AND dep.refobjid = r.oid AND dep.deptype = 'o'))
	AND NOT EXISTS (SELECT FROM pg_catalog.pg_namespace n
		WHERE n.nspowner = r.oid OR (n.nspname NOT IN ('app', 'migrations') AND has_schema_privilege(r.oid, n.oid, 'CREATE')))
	AND has_schema_privilege(r.oid, 'app', 'USAGE')
	AND has_schema_privilege(r.oid, 'app', 'CREATE') = is_migrator
	AND has_schema_privilege(r.oid, 'migrations', 'USAGE') = is_migrator
	AND has_schema_privilege(r.oid, 'migrations', 'CREATE') = is_migrator`

const OwnedSQL = `c.relkind = 'r' AND c.relpersistence = 'p' AND NOT c.relrowsecurity
    AND c.relowner = (current_database() || '_migrator')::regrole`

const RestrictedSQL = OwnedSQL + `
    AND NOT EXISTS (SELECT FROM aclexplode(c.relacl)
        WHERE grantee <> c.relowner AND (is_grantable OR NOT EXISTS (SELECT FROM rights WHERE login = grantee)))
    AND NOT EXISTS (SELECT FROM pg_catalog.pg_attribute a, aclexplode(a.attacl)
        WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
            AND (is_grantable OR NOT EXISTS (SELECT FROM rights WHERE login = grantee)))`

const ValidatedNotNullSQL = `EXISTS (
    SELECT FROM pg_catalog.pg_constraint
    WHERE conrelid = attrelid AND conkey = ARRAY[attnum]
        AND contype = 'n' AND convalidated AND conenforced AND NOT condeferrable)`

func ValidNames(names ...string) bool {
	for _, name := range names {
		if name == "" || strings.TrimSpace(name) != name {
			return false
		}
	}
	return len(names) != 0
}

package main

import (
	"embed"

	"example.com/backend/internal/platform/postgres/migrate"
)

//go:embed migrations/*.sql
var files embed.FS

func main() {
	management(files).WithChecks(
		migrate.InsertColumns("app.estimate_approvals", "tenant_id", "employee_id", "request_key", "estimate_id", "revision", "amount_minor"),
		migrate.PrimaryKey("app.estimate_history_access", "tenant_id", "employee_id", "estimate_id"),
		migrate.RequiredColumn("app.estimate_history_access", "tenant_id", "uuid"),
		migrate.RequiredColumn("app.estimate_history_access", "employee_id", "uuid"),
		migrate.RequiredColumn("app.estimate_history_access", "estimate_id", "uuid"),
		migrate.InsertColumns("app.estimate_history_access", "tenant_id", "employee_id", "estimate_id"),
		migrate.Check{Name: "history_permissions", SQL: `
			SELECT c.relkind = 'r' AND c.relpersistence = 'p' AND NOT c.relrowsecurity
				AND c.relowner = 'estimates_migrator'::regrole
				AND NOT (r.rolcanlogin OR r.rolsuper OR r.rolcreatedb OR r.rolcreaterole OR r.rolreplication OR r.rolbypassrls)
				AND NOT EXISTS (SELECT FROM pg_auth_members WHERE member = r.oid)
				AND has_schema_privilege(r.oid, 'app', 'USAGE') AND NOT has_schema_privilege(r.oid, 'app', 'CREATE')
				AND NOT has_schema_privilege(r.oid, 'migrations', 'USAGE,CREATE')
				AND has_table_privilege('estimates_app', c.oid, 'SELECT')
				AND has_table_privilege('estimates_app', c.oid, 'DELETE')
				AND has_table_privilege(r.oid, c.oid, 'SELECT')
				AND has_table_privilege(r.oid, c.oid, 'INSERT')
				AND has_table_privilege(r.oid, c.oid, 'DELETE')
				AND NOT EXISTS (SELECT FROM aclexplode(c.relacl) WHERE grantee <> c.relowner AND
					(is_grantable OR NOT (
						grantee = 'estimates_app'::regrole AND privilege_type IN ('SELECT','DELETE') OR
						grantee = r.oid AND privilege_type IN ('SELECT','INSERT','DELETE'))))
				AND NOT EXISTS (SELECT FROM pg_attribute, aclexplode(attacl) WHERE attrelid = c.oid)
				AND EXISTS (SELECT FROM pg_constraint WHERE conrelid = c.oid AND contype = 'f'
					AND convalidated AND conenforced AND NOT condeferrable AND confrelid = 'app.estimates'::regclass
					AND pg_get_constraintdef(oid) = 'FOREIGN KEY (tenant_id, estimate_id) REFERENCES estimates(tenant_id, id)')
			FROM pg_class c CROSS JOIN pg_roles r
			WHERE c.oid = 'app.estimate_history_access'::regclass AND r.rolname = 'estimates_history_admin'`},
	).Main()
}

package main

import (
	"embed"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
)

//go:embed migrations/*.sql
var files embed.FS

func main() {
	opts := approvals(files)
	opts = opts.WithChecks(
		migrate.TablePrivileges("app", postgres.TableAccess{Table: "app.estimates", Select: true, Update: []string{"revision", "amount_minor"}}),
		migrate.RequiredColumn("app.estimate_access", "can_manage", "boolean"),
		migrate.Check{Name: "management_permissions", SQL: `
			SELECT relkind = 'r' AND relpersistence = 'p' AND NOT relrowsecurity
				AND relowner = 'estimates_migrator'::regrole
				AND has_table_privilege('estimates_app', c.oid, 'SELECT')
				AND has_table_privilege('estimates_app', c.oid, 'DELETE')
				AND has_column_privilege('estimates_app', c.oid, 'lock_only', 'UPDATE')
				AND NOT EXISTS (SELECT FROM aclexplode(relacl) WHERE grantee <> relowner AND
					(grantee <> 'estimates_app'::regrole OR is_grantable OR privilege_type NOT IN ('SELECT','DELETE')))
				AND NOT EXISTS (SELECT FROM pg_attribute, aclexplode(attacl) WHERE attrelid = c.oid AND
					(grantee <> 'estimates_app'::regrole OR is_grantable OR privilege_type <> 'UPDATE' OR attname <> 'lock_only'))
				AND EXISTS (SELECT FROM pg_attribute a JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
					WHERE a.attrelid = c.oid AND a.attname = 'can_manage' AND pg_get_expr(d.adbin, d.adrelid) = 'false')
			FROM pg_class c WHERE c.oid = 'app.estimate_access'::regclass`},
		migrate.Receipts(),
	)
	opts.Main()
}

package schema

import (
	"embed"

	"example.com/backend/internal/platform/postgres/migrate"
)

//go:embed migrations/*.sql
var migrations embed.FS

func Options() migrate.Options {
	const existingEmployees = `SELECT has_table_privilege('confirmations_app', 'app.employees', 'SELECT')
		AND NOT has_any_column_privilege('confirmations_app', 'app.employees', 'INSERT,UPDATE')
		AND NOT has_table_privilege('confirmations_app', 'app.employees', 'DELETE,TRUNCATE')
		AND has_table_privilege('confirmations_app', 'app.confirmations', 'INSERT')
		AND NOT has_any_column_privilege('confirmations_app', 'app.confirmations', 'SELECT,UPDATE')
		AND NOT has_table_privilege('confirmations_app', 'app.confirmations', 'DELETE,TRUNCATE')`
	return migrate.Options{
		Owner: "confirmations", Roles: []string{"app"},
		Base:   migrate.Input{FS: migrations, VerifySQL: existingEmployees},
		Checks: []migrate.Check{migrate.Sessions()},
	}
}

package main

import (
	"embed"

	"example.org/acme/internal/platform/postgres/migrate"
)

//go:embed migrations/*.sql
var migrations embed.FS

func main() {
	migrate.Options{
		Owner: "staff", Roles: []string{"app"},
		Base: migrate.Input{FS: migrations, VerifySQL: `SELECT has_table_privilege('staff_app', 'app.staff', 'SELECT')
			AND NOT has_any_column_privilege('staff_app', 'app.staff', 'INSERT,UPDATE')`},
		Checks: []migrate.Check{migrate.Sessions()},
	}.Main()
}

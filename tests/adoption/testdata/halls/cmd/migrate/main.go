package main

import (
	"embed"

	"example.org/halls/halls"
	"example.org/halls/internal/platform/postgres/migrate"
)

//go:embed migrations/*.sql
var migrations embed.FS

func main() {
	opts := migrate.Options{Owner: "halls", Roles: []string{"app"}, Base: migrate.Input{FS: migrations}}
	opts = opts.WithChecks(
		migrate.Receipts(),
		migrate.Check{Name: "hall_schema", SQL: halls.SchemaSQL},
		migrate.PrimaryKey("app.hall", "tenant_id", "id"),
		migrate.RequiredColumn("app.hall", "name", "text"),
		migrate.RequiredColumn("app.hall", "revision", "bigint"),
		migrate.TablePrivileges("app", halls.Hall),
	)
	for _, table := range halls.GrantTables() {
		opts = opts.WithChecks(
			migrate.PrimaryKey(table.Table, "tenant_id", "hall_id", "account_id"),
			migrate.RequiredColumn(table.Table, "account_id", "uuid"),
			migrate.TablePrivileges("app", table),
		)
	}
	opts.Main()
}

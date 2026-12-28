package main

import (
	"embed"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
)

//go:embed migrations/*.sql
var files embed.FS

func main() {
	opts := migrate.Options{Owner: "studio", Roles: []string{"app"}, Base: migrate.Input{FS: files}}
	opts.Checks = []migrate.Check{
		migrate.PrimaryKey("devices", "id"),
		migrate.TablePrivileges("app", postgres.TableAccess{Table: "devices", Select: true, Insert: true}),
	}
	opts.Main()
}

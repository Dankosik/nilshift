package main

import (
	"embed"

	"example.com/backend/delivery/mileage"
	"example.com/backend/internal/platform/postgres/migrate"
)

//go:embed migrations/*.sql
var history embed.FS

func main() {
	migrate.WithInboxVerification(migrate.Options{
		Owner: "mileage", Roles: []string{"worker"},
		Base: migrate.Input{FS: history},
		Checks: []migrate.Check{
			migrate.TablePrivileges("worker", mileage.Trips),
			migrate.PrimaryKey(mileage.Trips.Table, "logical_consumer", "entity"),
			migrate.RequiredColumn(mileage.Trips.Table, "metres", "bigint"),
		},
	}).Main()
}

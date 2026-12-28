package main

import (
	"embed"

	"example.com/backend/delivery/journal"
	"example.com/backend/internal/platform/postgres/migrate"
)

//go:embed migrations/*.sql
var history embed.FS

func main() {
	migrate.WithInboxVerification(migrate.Options{Owner: "journal", Roles: []string{"worker"},
		Base: migrate.Input{FS: history},
		Checks: []migrate.Check{
			migrate.TablePrivileges("worker", journal.Moves),
			migrate.PrimaryKey(journal.Moves.Table, "event_id"),
			migrate.RequiredColumn(journal.Moves.Table, "metres", "bigint"),
		},
	}).Main()
}

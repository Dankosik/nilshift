package main

import (
	"embed"
	"example.com/backend/internal/platform/postgres/migrate"
)

//go:embed migrations/*.sql
var history embed.FS

func main() {
	migrate.WithInboxVerification(migrate.Options{Owner: "journal", Roles: []string{"worker"},
		Base: migrate.Input{FS: history, VerifySQL: "SELECT has_table_privilege('journal_worker','app.moves','INSERT')"},
	}).Main()
}

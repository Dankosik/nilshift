package main

import (
	"embed"

	"example.com/backend/internal/platform/postgres/migrate"
)

//go:embed migrations/*.sql
var history embed.FS

func main() {
	migrate.WithInboxVerification(migrate.Options{
		Owner: "mileage", Roles: []string{"worker"},
		Base: migrate.Input{FS: history, VerifySQL: "SELECT has_table_privilege('mileage_worker','app.trips','INSERT') AND has_table_privilege('mileage_worker','app.trips','SELECT') AND has_column_privilege('mileage_worker','app.trips','metres','UPDATE')"},
	}).Main()
}

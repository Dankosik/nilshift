package schema

import (
	"embed"

	"example.com/backend/internal/platform/postgres/migrate"
)

//go:embed migrations/*.sql
var migrationFiles embed.FS

//go:embed verify.sql
var verifySQL string

func Migrations() migrate.Input {
	const existingCustomers = " AND NOT has_any_column_privilege('booking_app', 'app.customers', 'INSERT')"
	return migrate.Input{FS: migrationFiles, VerifySQL: verifySQL + existingCustomers}
}

func SiteBase() migrate.Input {
	return migrate.Input{FS: migrationFiles, VerifySQL: verifySQL}
}

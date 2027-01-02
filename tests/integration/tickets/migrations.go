package tickets

import (
	"embed"

	"example.com/backend/internal/platform/exports/exportmigrate"
	"example.com/backend/internal/platform/postgres/migrate"
)

//go:embed migrations/*.sql
var migrationFiles embed.FS

//go:embed verify.sql
var verifySQL string

func Migrations() migrate.Options {
	return exportmigrate.CommandProducer("tickets", migrate.Input{
		FS: migrationFiles, VerifySQL: migrate.RuntimeRolesSQL + verifySQL,
	})
}

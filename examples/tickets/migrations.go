package tickets

import (
	"embed"

	"example.com/backend/internal/platform/exportjob/migrate"
	"example.com/backend/internal/platform/postgres/migrate"
)

//go:embed migrations/*.sql
var migrationFiles embed.FS

//go:embed verify.sql
var verifySQL string

func Migrations() migrate.Options {
	return migrate.WithReceiptVerification(exportmigrate.AppProducer("tickets", migrate.Input{
		FS: migrationFiles, VerifySQL: migrate.RuntimeRolesSQL + verifySQL,
	}))
}

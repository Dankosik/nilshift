package tickets

import (
	"embed"

	"example.com/backend/internal/platform/jobs/migrate"
	"example.com/backend/internal/platform/postgres/migrate"
)

//go:embed migrations/*.sql
var migrationFiles embed.FS

//go:embed verify.sql
var verifySQL string

func Migrations() migrate.Options {
	return migrate.WithReceiptVerification(migrate.Options{
		Owner:           "tickets",
		Roles:           []string{"app", "worker"},
		Base:            migrate.Input{FS: migrationFiles, VerifySQL: migrate.RuntimeRolesSQL + verifySQL},
		River:           jobsmigrate.Apply,
		SchemaVerifySQL: []string{jobsmigrate.VerifyWorkerWithAppEnqueueSQL},
	})
}

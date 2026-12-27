package attachments

import (
	"embed"

	"example.com/backend/internal/platform/jobs/migrate"
	"example.com/backend/internal/platform/postgres/migrate"
	sweepmigrate "example.com/backend/internal/platform/versionsweep/migrate"
)

//go:embed migrations/*.sql
var migrations embed.FS

//go:embed verify.sql
var verifySQL string

func Migrations() migrate.Options {
	return migrate.WithReceiptVerification(migrate.Options{
		Owner: "attachments", Roles: []string{"app", "worker"},
		Base:            migrate.Input{FS: migrations, VerifySQL: verifySQL},
		River:           jobsmigrate.Apply,
		SchemaVerifySQL: []string{jobsmigrate.VerifyWorkerOnlySQL, sweepmigrate.VerifyAttachmentScanSQL},
	})
}

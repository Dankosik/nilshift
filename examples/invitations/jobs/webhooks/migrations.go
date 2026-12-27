package webhooks

import (
	"embed"

	"example.com/backend/examples/invitations"
	"example.com/backend/examples/invitations/jobs"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/resenddelivery/schema"
)

//go:embed migrations/*.sql
var files embed.FS

func Migrations() migrate.Options {
	return migrate.WithReceiptVerification(schema.AppProducer("invitations", invitations.Migrations(), jobs.Migrations(), files))
}

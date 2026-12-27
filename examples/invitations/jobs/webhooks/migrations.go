package webhooks

import (
	"embed"

	"example.com/backend/examples/invitations"
	"example.com/backend/examples/invitations/jobs"
	"example.com/backend/internal/platform/mail/resenddelivery/schema"
	"example.com/backend/internal/platform/postgres/migrate"
)

//go:embed migrations/*.sql
var files embed.FS

func Migrations() migrate.Options {
	return migrate.WithReceipts(schema.AppProducer("invitations", invitations.Migrations(), jobs.Migrations(), files))
}

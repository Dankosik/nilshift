package webhooks

import (
	"embed"

	"example.com/backend/examples/invitations"
	"example.com/backend/examples/invitations/jobs"
	"example.com/backend/examples/invitations/jobs/deliveryschema"
	"example.com/backend/internal/platform/mail/migrate"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/webhook/ingest/schema"
)

//go:embed migrations/*.sql
var files embed.FS

func Migrations() migrate.Options {
	plan := mailmigrate.AppProducer("invitations", invitations.Migrations(), jobs.Migrations())
	plan.Extra = append(plan.Extra, deliveryschema.Migrations(), migrate.Input{FS: files, VerifySQL: schema.VerifyRecoverySQL})
	return plan
}

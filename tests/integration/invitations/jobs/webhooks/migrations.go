package webhooks

import (
	"embed"
	"testing/fstest"

	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/resenddelivery/schema"
	"example.com/backend/tests/integration/invitations"
	"example.com/backend/tests/integration/invitations/jobs"
)

//go:embed migrations/*.sql
var files embed.FS

func Migrations() migrate.Options {
	tracking := fstest.MapFS{}
	for previous, current := range map[string]string{
		"00006_delivery.sql":         "00011_delivery.sql",
		"00007_webhooks.sql":         "00012_webhooks.sql",
		"00008_webhook_recovery.sql": "00013_webhook_recovery.sql",
		"00009_request_witness.sql":  "00014_request_witness.sql",
	} {
		data, err := files.ReadFile("migrations/" + previous)
		if err != nil {
			return migrate.Options{}
		}
		tracking[current] = &fstest.MapFile{Data: data}
	}
	return migrate.WithReceiptVerification(schema.AppProducer("invitations", invitations.Migrations(), jobs.Migrations(), tracking))
}

func ExistingTrackingMigrations() migrate.Options {
	return migrate.WithReceiptVerification(schema.AppProducer("invitations", invitations.Migrations(), jobs.Migrations(), files))
}

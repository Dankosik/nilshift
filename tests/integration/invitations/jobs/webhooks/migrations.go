package webhooks

import (
	"embed"
	"fmt"
	"testing/fstest"

	"example.com/backend/internal/platform/mail/resenddelivery/schema"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/integration/invitations"
	"example.com/backend/tests/integration/invitations/jobs"
)

//go:embed migrations/*.sql
var files embed.FS

func Migrations() migrate.Options {
	return trackingMigrations(16)
}

func RetainedTrackingMigrations() migrate.Options {
	return trackingMigrations(11)
}

func trackingMigrations(first int) migrate.Options {
	tracking := fstest.MapFS{}
	for i, name := range []string{"delivery", "webhooks", "webhook_recovery", "request_witness"} {
		data, err := files.ReadFile(fmt.Sprintf("migrations/%05d_%s.sql", 6+i, name))
		if err != nil {
			return migrate.Options{}
		}
		current := fmt.Sprintf("%05d_%s.sql", first+i, name)
		tracking[current] = &fstest.MapFile{Data: data}
	}
	return schema.AppProducer("invitations", invitations.Migrations(), jobs.Migrations(), tracking).WithChecks(migrate.Receipts())
}

func ExistingTrackingMigrations() migrate.Options {
	return schema.AppProducer("invitations", invitations.Migrations(), jobs.Migrations(), files).WithChecks(migrate.Receipts())
}

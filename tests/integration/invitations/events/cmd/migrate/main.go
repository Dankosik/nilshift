package main

import (
	"example.com/backend/internal/platform/jobs/jobsmigrate"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/integration/invitations"
	"example.com/backend/tests/integration/invitations/events"
)

func main() {
	producer := jobsmigrate.AppProducer("invitations", invitations.Migrations())
	producer.Extra = []migrate.Input{{FS: events.MigrationsFS, VerifySQL: events.VerifySQL}}
	producer.WithChecks(migrate.Receipts()).Main()
}

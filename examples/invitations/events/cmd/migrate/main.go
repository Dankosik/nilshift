package main

import (
	"example.com/backend/examples/invitations"
	"example.com/backend/examples/invitations/events"
	"example.com/backend/internal/platform/jobs/migrate"
	"example.com/backend/internal/platform/postgres/migrate"
)

func main() {
	producer := jobsmigrate.AppProducer("invitations", invitations.Migrations())
	producer.Extra = []migrate.Input{{FS: events.MigrationsFS, VerifySQL: events.VerifySQL}}
	migrate.WithReceiptVerification(producer).Main()
}

package main

import (
	"example.com/backend/internal/platform/mail/mailmigrate"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/integration/invitations"
	"example.com/backend/tests/integration/invitations/jobs"
)

func main() {
	producer := mailmigrate.AppProducer("invitations", invitations.Migrations(), jobs.Migrations())
	producer.WithChecks(migrate.Receipts()).Main()
}

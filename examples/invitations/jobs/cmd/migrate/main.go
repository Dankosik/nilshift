package main

import (
	"example.com/backend/examples/invitations"
	"example.com/backend/examples/invitations/jobs"
	"example.com/backend/internal/platform/mail/migrate"
	"example.com/backend/internal/platform/postgres/migrate"
)

func main() {
	producer := mailmigrate.AppProducer("invitations", invitations.Migrations(), jobs.Migrations())
	migrate.WithReceiptVerification(producer).Main()
}

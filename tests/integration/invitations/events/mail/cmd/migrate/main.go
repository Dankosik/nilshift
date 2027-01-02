package main

import (
	"example.com/backend/internal/platform/mail/mailmigrate"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/integration/invitations/events/mail"
)

func main() {
	producer := mailmigrate.WorkerProducer("mail", migrate.Input{FS: mail.MigrationsFS})
	producer.WithChecks(migrate.Inbox()).Main()
}

package main

import (
	"example.com/backend/examples/invitations/events/mail"
	"example.com/backend/internal/platform/mail/migrate"
	"example.com/backend/internal/platform/postgres/migrate"
)

func main() {
	producer := mailmigrate.WorkerProducer("mail", migrate.Input{FS: mail.MigrationsFS})
	migrate.WithInboxVerification(producer).Main()
}

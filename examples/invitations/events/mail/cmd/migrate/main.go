package main

import (
	"example.com/backend/examples/invitations/events/mail"
	"example.com/backend/internal/platform/inbox/migrate"
	"example.com/backend/internal/platform/jobs/migrate"
	"example.com/backend/internal/platform/mail/migrate"
	"example.com/backend/internal/platform/postgres/migrate"
)

func main() {
	migrate.Options{
		Owner:           "mail",
		Roles:           []string{"worker"},
		Base:            migrate.Input{FS: mail.MigrationsFS, VerifySQL: mail.VerifySQL},
		River:           jobsmigrate.Apply,
		SchemaVerifySQL: []string{jobsmigrate.VerifyWorkerOnlySQL, inboxmigrate.VerifyInboxSQL, mailmigrate.VerifyMailWithWorkerEnqueueSQL},
	}.Main()
}

package main

import (
	"example.com/backend/examples/messaging/projection/schema"
	"example.com/backend/internal/platform/inbox/migrate"
	"example.com/backend/internal/platform/jobs/migrate"
	"example.com/backend/internal/platform/postgres/migrate"
)

func main() {
	migrate.WithInboxVerification(migrate.Options{
		Owner:           "projection",
		Roles:           []string{"worker"},
		Base:            migrate.Input{FS: schema.MigrationsFS, VerifySQL: schema.VerifySQL},
		River:           jobsmigrate.Apply,
		SchemaVerifySQL: []string{jobsmigrate.VerifyWorkerOnlySQL, inboxmigrate.VerifyOrderedPublicationSQL},
	}).Main()
}

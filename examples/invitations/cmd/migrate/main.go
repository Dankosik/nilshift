package main

import (
	"example.com/backend/examples/invitations/schema"
	"example.com/backend/internal/platform/mail/mailmigrate"
	"example.com/backend/internal/platform/postgres/migrate"
)

func main() {
	opts := mailmigrate.AppProducer("invitations", migrate.Input{FS: schema.Files, VerifySQL: schema.Verify})
	opts.WithChecks(migrate.Receipts()).Main()
}

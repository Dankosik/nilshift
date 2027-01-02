package main

import (
	"embed"

	"example.com/backend/internal/platform/mail/mailmigrate"
	"example.com/backend/internal/platform/postgres/migrate"
)

//go:embed migrations/*.sql
var files embed.FS

func main() {
	opts := mailmigrate.AppProducer("studio", migrate.Input{FS: files})
	opts.WithChecks(migrate.Receipts()).Main()
}

package main

import (
	"example.com/backend/examples/messaging/projection/schema"
	"example.com/backend/internal/platform/postgres/migrate"
)

func main() {
	migrate.WithInboxVerification(migrate.Options{
		Owner: "snapshots",
		Roles: []string{"worker"},
		Base:  migrate.Input{FS: schema.MigrationsFS, VerifySQL: schema.VerifySQL},
	}).Main()
}

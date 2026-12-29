package main

import (
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/messaging/projection/schema"
)

func main() {
	migrate.Options{
		Owner:  "snapshots",
		Roles:  []string{"worker"},
		Base:   migrate.Input{FS: schema.MigrationsFS, VerifySQL: schema.VerifySQL},
		Checks: []migrate.Check{migrate.Inbox()},
	}.Main()
}

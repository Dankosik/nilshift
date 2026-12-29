package main

import (
	"example.com/backend/examples/audit/schema"
	"example.com/backend/internal/platform/postgres/migrate"
)

func main() {
	migrate.Options{
		Owner:  "audit",
		Roles:  []string{"worker"},
		Base:   migrate.Input{FS: schema.MigrationsFS, VerifySQL: schema.VerifySQL},
		Checks: []migrate.Check{migrate.Inbox()},
	}.Main()
}

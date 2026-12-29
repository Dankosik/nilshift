package main

import (
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/integration/inventory"
	"example.com/backend/tests/integration/inventory/events"
)

func main() {
	migrate.Options{
		Owner:  "inventory",
		Roles:  []string{"app", "worker"},
		Base:   inventory.Migrations(),
		Extra:  []migrate.Input{{FS: events.MigrationsFS, VerifySQL: events.VerifySQL}},
		Checks: []migrate.Check{migrate.Inbox()},
	}.Main()
}

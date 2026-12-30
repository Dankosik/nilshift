package main

import (
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/integration/invitations"
)

func main() {
	migrate.Options{
		Owner:  "invitations",
		Roles:  []string{"app"},
		Base:   invitations.Migrations(),
		Checks: []migrate.Check{migrate.Receipts()},
	}.Main()
}

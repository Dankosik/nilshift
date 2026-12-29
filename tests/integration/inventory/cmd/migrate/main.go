package main

import (
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/integration/inventory"
)

func main() {
	migrate.Options{
		Owner: "inventory",
		Roles: []string{"app"},
		Base:  inventory.Migrations(),
	}.Main()
}

package main

import (
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/integration/booking/schema"
)

func main() {
	migrate.Options{
		Owner: "booking",
		Roles: []string{"app"},
		Base:  schema.Migrations(),
	}.Main()
}

package main

import (
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/integration/notes"
)

func main() {
	migrate.Options{
		Owner: "notes",
		Roles: []string{"app"},
		Base:  migrate.Input{FS: notes.MigrationsFS, VerifySQL: notes.VerifySQL},
	}.Main()
}

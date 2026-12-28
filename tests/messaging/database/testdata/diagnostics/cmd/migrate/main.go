package main

import (
	"os"

	"example.com/backend/internal/platform/postgres/migrate"
)

func main() {
	migrate.Options{
		Owner: "studio",
		Roles: []string{"app"},
		Base:  migrate.Input{FS: os.DirFS(".")},
	}.Main()
}

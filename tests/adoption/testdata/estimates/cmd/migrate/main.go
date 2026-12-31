package main

import (
	"embed"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
)

//go:embed migrations/00001_river.sql migrations/00002_enqueue_app.sql migrations/00003_estimates.sql
var files embed.FS

func main() {
	opts := approvals(files)
	opts = opts.WithChecks(
		migrate.TablePrivileges("app", postgres.TableAccess{Table: "app.estimates", Select: true, Update: []string{"lock_only"}}),
		migrate.TablePrivileges("app", postgres.TableAccess{Table: "app.estimate_access", Select: true, Update: []string{"lock_only"}}),
	)
	opts.Main()
}

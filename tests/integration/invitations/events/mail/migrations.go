package mail

import "embed"

//go:embed migrations/*.sql
var MigrationsFS embed.FS

package schema

import "embed"

//go:embed migrations/*.sql
var Files embed.FS

//go:embed verify.sql
var Verify string

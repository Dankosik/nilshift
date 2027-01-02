// Package schema embeds the PostgreSQL migrations and post-migration
// verification query for the fulfillment worker example.
package schema

import "embed"

// Files embeds the ordered Goose SQL migration files for the fulfillment database.
//
//go:embed migrations/*.sql
var Files embed.FS

// Verify embeds the post-migration SQL privilege and trigger verification query.
//
//go:embed verify.sql
var Verify string

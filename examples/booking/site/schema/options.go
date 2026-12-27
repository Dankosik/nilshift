package schema

import (
	"embed"

	"example.com/backend/examples/booking/schema"
	"example.com/backend/internal/platform/postgres/migrate"
)

//go:embed migrations/*.sql
var migrations embed.FS

func Options() migrate.Options {
	const registration = `SELECT has_column_privilege('booking_app', 'app.customers', 'issuer', 'INSERT')
		AND has_column_privilege('booking_app', 'app.customers', 'subject', 'INSERT')
		AND NOT has_column_privilege('booking_app', 'app.customers', 'account_id', 'INSERT')`
	return migrate.WithSessionVerification(migrate.Options{
		Owner: "booking", Roles: []string{"app"}, Base: schema.SiteBase(),
		Extra: []migrate.Input{{FS: migrations, VerifySQL: registration}},
	})
}

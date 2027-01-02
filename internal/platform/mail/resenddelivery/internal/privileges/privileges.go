// Package privileges declares the PostgreSQL grants shared between tracked
// Resend delivery runtime checks and migration verification.
package privileges

import "example.com/backend/internal/platform/postgres"

// WorkerTables returns the least-privilege table grants required by the
// tracked Resend worker role.
func WorkerTables() []postgres.TableAccess {
	return []postgres.TableAccess{
		{
			Table:         "app.resend_attempts",
			Select:        true,
			InsertColumns: []string{"delivery_id", "source_id", "recipient", "request_witness"},
			Update:        []string{"hold_reason"},
		},
		{
			Table:  "app.resend_bindings",
			Select: true,
			Insert: true,
		},
		{
			Table:  "app.mail_delivered",
			Select: true,
			Insert: true,
		},
	}
}

// Package schema defines migration verification options for tracked Resend
// delivery and webhook recovery tables.
package schema

import (
	"io/fs"

	"example.com/backend/internal/platform/mail/mailmigrate"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/webhook/ingest/schema"
)

// AppProducer returns migration options extending mailmigrate.AppProducer with
// webhook recovery verification and least-privilege checks on
// app.resend_attempts, app.resend_bindings, and app.mail_delivered.
func AppProducer(owner string, base, mail migrate.Input, snapshots fs.FS) migrate.Options {
	plan := mailmigrate.AppProducer(owner, base, mail)
	plan.Extra = append(plan.Extra, migrate.Input{FS: snapshots, VerifySQL: schema.VerifyRecoverySQL})
	return plan.WithChecks(
		migrate.TablePrivileges("worker", postgres.TableAccess{
			Table:         "app.resend_attempts",
			Select:        true,
			InsertColumns: []string{"delivery_id", "source_id", "recipient", "request_witness"},
			Update:        []string{"hold_reason"},
		}),
		migrate.TablePrivileges("worker", postgres.TableAccess{
			Table:  "app.resend_bindings",
			Select: true,
			Insert: true,
		}),
		migrate.TablePrivileges("worker", postgres.TableAccess{
			Table:  "app.mail_delivered",
			Select: true,
			Insert: true,
		}),
		migrate.RequiredColumn("app.resend_attempts", "authorized_at", "timestamptz"),
		migrate.Check{Name: "app.resend_attempts.authorized_at.default", SQL: authorizedDefaultSQL},
	)
}

const authorizedDefaultSQL = `SELECT EXISTS (
    SELECT FROM pg_catalog.pg_attribute a
    JOIN pg_catalog.pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
    WHERE a.attrelid = 'app.resend_attempts'::regclass AND a.attname = 'authorized_at'
        AND a.attnum > 0 AND NOT a.attisdropped
        AND pg_get_expr(d.adbin, d.adrelid) = 'clock_timestamp()'
)`

// Package paymentschema embeds PostgreSQL migrations and least-privilege
// verification options for local, event-outbox, and test-mode Stripe payment
// profiles.
package paymentschema

import (
	"embed"
	"io/fs"

	"example.com/backend/internal/platform/internal/tablecheck"
	"example.com/backend/internal/platform/jobs/jobsmigrate"
	"example.com/backend/internal/platform/payments/paymentstate"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
)

//go:embed migrations/*.sql
var migrationFiles embed.FS

//go:embed verify.sql
var verifySQL string

const (
	profileStripeBase = "stripebase"
	profileStripe     = "stripe"

	expectedColumnsSQL = `, expected AS (
	SELECT
		ARRAY[
			'payment_id', 'tenant_id', 'principal_id', 'reservation_id', 'order_id',
			'amount_minor', 'currency', 'pay_by', 'status', 'last_error_code',
			'decline_code', 'created_at', 'finalized_at'
		] AS readable,
		ARRAY[` + paymentstate.PaymentInsertColumns + `] ||
			CASE WHEN current_database() = '` + paymentstate.StripeOwner + `' THEN ARRAY['stripe_account'] ELSE '{}'::text[] END AS writable,
		ARRAY[` + paymentstate.PaymentUpdateColumns + `] AS mutable
)
`
)

//go:embed publications.sql
var verifyPublications string

//go:embed profiles/*/*.sql
var profiles embed.FS

// LocalMigrations returns migration options for the payments database in
// local-settlement mode (without event publication outbox tables).
func LocalMigrations() migrate.Options {
	return migrationOptions(paymentstate.SettlementLocal)
}

// EventsMigrations returns migration options for the payments database in
// events-settlement mode, adding app.payment_publications verification.
func EventsMigrations() migrate.Options {
	return migrationOptions(paymentstate.SettlementEvents)
}

func profile(name, verify string) migrate.Input {
	files, err := fs.Sub(profiles, "profiles/"+name)
	if err != nil {
		return migrate.Input{}
	}
	return migrate.Input{FS: files, VerifySQL: verify}
}

func baseVerifySQL() string {
	return migrate.RuntimeRolesSQL + expectedColumnsSQL + verifySQL +
		" AND " + paymentstate.AcceptanceChecksSQL +
		` AND EXISTS (SELECT FROM pg_class c WHERE c.oid = 'app.payments'::regclass AND ` + tablecheck.RestrictedSQL + `)`
}

func modeVerifySQL(mode string) string {
	query := "SELECT (SELECT mode FROM app.settlement_mode) = '" + mode + "'"
	if mode == paymentstate.SettlementEvents {
		query += " AND (" + verifyPublications + ")"
	}
	return query
}

func migrationOptions(mode string) migrate.Options {
	opts := jobsmigrate.AppProducer(paymentstate.Owner, migrate.Input{
		FS:        migrationFiles,
		VerifySQL: baseVerifySQL(),
	})
	opts.Extra = []migrate.Input{profile(mode, modeVerifySQL(mode))}
	opts = opts.WithChecks(
		migrate.TablePrivileges("worker", postgres.TableAccess{Table: "app.payment_facts", Select: true, Insert: true}),
		migrate.TablePrivileges("worker", postgres.TableAccess{Table: "app.payment_disputes", Select: true, Insert: true}),
		migrate.TablePrivileges("worker", postgres.TableAccess{Table: "app.settlement_mode", Select: true}),
	)
	if mode == paymentstate.SettlementEvents {
		opts = opts.WithChecks(
			migrate.TablePrivileges("worker", postgres.TableAccess{Table: "app.payment_publications", Select: true, Insert: true}),
		)
	}
	return opts.WithChecks(migrate.Receipts())
}

package paymentschema

import (
	"example.com/backend/internal/platform/internal/tablecheck"
	"example.com/backend/internal/platform/payments/paymentstate"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/webhook/ingest/schema"
)

// StripeLocalMigrations returns migration options for the test-mode paystripe
// database in local-settlement mode with dedicated webhook receiver tables.
func StripeLocalMigrations() migrate.Options { return stripeMigrations(LocalMigrations()) }

// StripeEventsMigrations returns migration options for the test-mode paystripe
// database in events-settlement mode with dedicated webhook receiver and
// outbox publication tables.
func StripeEventsMigrations() migrate.Options { return stripeMigrations(EventsMigrations()) }

func stripeMigrations(opts migrate.Options) migrate.Options {
	const verifyWebhook = "SELECT (" + schema.VerifyDedicatedRecoverySQL + ") AND " + paymentstate.StripeWebhookAccessSQL
	opts.Owner = paymentstate.StripeOwner
	opts.Roles = append(opts.Roles, "webhook")
	opts.Extra = append(opts.Extra, profile("stripebase", ""), profile("stripe", verifyWebhook))
	return opts.WithChecks(
		migrate.TablePrivileges("worker", postgres.TableAccess{Table: "app.stripe_intents", Select: true, Insert: true}),
		migrate.Check{Name: "stripe", Requires: "app", SQL: verifyStripe},
	)
}

const verifyStripe = `WITH rights(login) AS (VALUES ('paystripe_app'::regrole), ('paystripe_worker'::regrole), ('paystripe_webhook'::regrole))
SELECT EXISTS (SELECT FROM pg_catalog.pg_class c WHERE c.oid='app.stripe_profile'::regclass AND ` + tablecheck.RestrictedSQL + `)
    AND bool_and(has_table_privilege(login,'app.stripe_profile','SELECT')
        AND NOT has_any_column_privilege(login,'app.stripe_profile','INSERT,UPDATE,REFERENCES')
        AND NOT has_table_privilege(login,'app.stripe_profile','DELETE,TRUNCATE,TRIGGER,MAINTAIN'))
    AND (WITH rights AS (SELECT 'paystripe_worker'::regrole AS login)
        SELECT EXISTS (SELECT FROM pg_catalog.pg_class c WHERE c.oid='app.stripe_dispatch'::regclass AND ` + tablecheck.RestrictedSQL + `)
        AND has_table_privilege('paystripe_worker','app.stripe_dispatch','SELECT')
        AND NOT has_table_privilege('paystripe_worker','app.stripe_dispatch','DELETE,TRUNCATE,TRIGGER,MAINTAIN')
        AND array_agg(attname::text) @> ARRAY['payment_id','confirm_authorized_at','stop_reason']
        AND bool_and(NOT has_column_privilege(login,attrelid,attnum,'REFERENCES')
            AND has_column_privilege(login,attrelid,attnum,'INSERT') = (attname='payment_id')
            AND has_column_privilege(login,attrelid,attnum,'UPDATE') = (attname IN ('confirm_authorized_at','stop_reason')))
        FROM rights CROSS JOIN pg_catalog.pg_attribute
        WHERE attrelid='app.stripe_dispatch'::regclass AND attnum > 0 AND NOT attisdropped)
FROM rights WHERE login <> 'paystripe_webhook'::regrole`

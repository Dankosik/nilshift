package paymentschema

import (
	"io/fs"

	"example.com/backend/internal/platform/paymentstate"
	"example.com/backend/internal/platform/postgres/migrate"
)

func StripeLocalMigrations() migrate.Options  { return stripeMigrations(LocalMigrations()) }
func StripeEventsMigrations() migrate.Options { return stripeMigrations(EventsMigrations()) }

func stripeMigrations(options migrate.Options) migrate.Options {
	files, err := fs.Sub(profiles, "profiles/stripebase")
	if err != nil {
		return migrate.Options{}
	}
	options.Owner = paymentstate.StripeOwner
	options.Roles = append(options.Roles, "webhook")
	options.Extra = append(options.Extra, migrate.Input{FS: files}, stripeNoticeMigration())
	options.Checks = append(options.Checks, migrate.Check{Name: "stripe", Requires: "app", SQL: `SELECT
        (SELECT count(*) = 2 FROM pg_catalog.pg_class c
            WHERE c.oid IN ('app.stripe_intents'::regclass, 'app.stripe_dispatch'::regclass)
                AND ` + migrate.WorkerTableSQL + `)
        AND has_table_privilege('paystripe_worker','app.stripe_intents','SELECT')
        AND has_table_privilege('paystripe_worker','app.stripe_intents','INSERT')
        AND NOT has_any_column_privilege('paystripe_worker','app.stripe_intents','UPDATE')
        AND NOT has_table_privilege('paystripe_worker','app.stripe_intents','DELETE,TRUNCATE,TRIGGER,MAINTAIN')
        AND NOT has_any_column_privilege('paystripe_worker','app.stripe_intents','REFERENCES')
        AND NOT has_any_column_privilege('paystripe_app','app.stripe_intents','SELECT,INSERT,UPDATE')
        AND NOT has_table_privilege('paystripe_app','app.stripe_intents','DELETE,TRUNCATE')
        AND has_column_privilege('paystripe_app','app.payments','stripe_account','INSERT')
        AND NOT has_column_privilege('paystripe_worker','app.payments','stripe_account','UPDATE')
        AND NOT has_any_column_privilege('paystripe_app','app.stripe_dispatch','SELECT,INSERT,UPDATE')
        AND NOT has_table_privilege('paystripe_app','app.stripe_dispatch','DELETE,TRUNCATE')
        AND has_table_privilege('paystripe_worker','app.stripe_dispatch','SELECT')
        AND has_column_privilege('paystripe_worker','app.stripe_dispatch','payment_id','INSERT')
        AND NOT has_column_privilege('paystripe_worker','app.stripe_dispatch','payment_id','UPDATE')
        AND has_column_privilege('paystripe_worker','app.stripe_dispatch','confirm_authorized_at','UPDATE')
        AND has_column_privilege('paystripe_worker','app.stripe_dispatch','stop_reason','UPDATE')
        AND NOT has_column_privilege('paystripe_worker','app.stripe_dispatch','confirm_authorized_at','INSERT')
        AND NOT has_column_privilege('paystripe_worker','app.stripe_dispatch','stop_reason','INSERT')
        AND NOT has_any_column_privilege('paystripe_worker','app.stripe_dispatch','REFERENCES')
        AND NOT has_table_privilege('paystripe_worker','app.stripe_dispatch','DELETE,TRUNCATE,TRIGGER,MAINTAIN')
        AND bool_and(has_table_privilege(login,'app.stripe_profile','SELECT')
            AND NOT has_any_column_privilege(login,'app.stripe_profile','INSERT,UPDATE')
            AND NOT has_table_privilege(login,'app.stripe_profile','DELETE,TRUNCATE'))
        FROM (VALUES ('paystripe_app'), ('paystripe_worker')) AS roles(login)`})
	return options
}

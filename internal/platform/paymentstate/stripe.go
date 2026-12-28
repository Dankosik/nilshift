package paymentstate

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs/privileges"
	"example.com/backend/internal/platform/postgres"
)

const (
	StripeOwner        = "paystripe"
	StripeWebhookScope = "payments"
)

const StripeWebhookAccessSQL = `
    (WITH roles(login, worker, enqueue) AS (VALUES ('paystripe_webhook'::regrole, false, true))
    ` + privileges.VerifyRolesSQL + `)
    AND NOT EXISTS (SELECT FROM (VALUES ('app.webhook_events'),('app.webhook_conflicts')) AS receipts(rel)
        WHERE has_any_column_privilege('paystripe_app',rel,'SELECT,INSERT,UPDATE,REFERENCES')
           OR has_table_privilege('paystripe_app',rel,'DELETE,TRUNCATE,TRIGGER,MAINTAIN'))
    AND has_table_privilege('paystripe_webhook','app.stripe_profile','SELECT')
    AND NOT has_any_column_privilege('paystripe_webhook','app.stripe_profile','INSERT,UPDATE,REFERENCES')
    AND NOT has_table_privilege('paystripe_webhook','app.stripe_profile','DELETE,TRUNCATE,TRIGGER,MAINTAIN')
    AND NOT EXISTS (SELECT FROM pg_class c WHERE c.relnamespace='app'::regnamespace
        AND c.relkind IN ('r','p') AND c.relname NOT IN ('webhook_events','webhook_conflicts','stripe_profile','river_job')
        AND (has_any_column_privilege('paystripe_webhook',c.oid,'SELECT,INSERT,UPDATE,REFERENCES')
            OR has_table_privilege('paystripe_webhook',c.oid,'DELETE,TRUNCATE,TRIGGER,MAINTAIN')))
    AND EXISTS (SELECT FROM pg_policy p JOIN pg_class c ON c.oid=p.polrelid
        WHERE c.oid='app.river_job'::regclass AND c.relrowsecurity AND p.polname='river_access'
        AND p.polpermissive AND p.polcmd='*' AND 0::oid=ANY(p.polroles)
        AND p.polwithcheck IS NULL AND pg_get_expr(p.polqual,p.polrelid) = 'true')
    AND EXISTS (SELECT FROM pg_policy p JOIN pg_class c ON c.oid=p.polrelid
        WHERE c.oid='app.river_job'::regclass AND c.relrowsecurity AND p.polname='webhook_jobs'
        AND NOT p.polpermissive AND p.polcmd='*' AND 'paystripe_webhook'::regrole=ANY(p.polroles)
        AND p.polwithcheck IS NULL
        AND pg_get_expr(p.polqual,p.polrelid) = $$((kind = 'webhook_v1'::text) AND (queue = 'webhook'::text))$$)`

func CheckStripe(ctx context.Context, pool *pgxpool.Pool, accountID string) error {
	return postgres.CheckAccess(ctx, pool, `SELECT current_database()=$1
        AND count(*)=1 AND bool_and(account_id=$2 AND NOT live_mode)
        AND NOT has_any_column_privilege('app.stripe_profile','INSERT,UPDATE')
        AND NOT has_table_privilege('app.stripe_profile','DELETE,TRUNCATE')
        FROM app.stripe_profile`, StripeOwner, accountID)
}

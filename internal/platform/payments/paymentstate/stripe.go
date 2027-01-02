package paymentstate

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs/privileges"
	"example.com/backend/internal/platform/postgres"
)

const (
	// StripeOwner is the dedicated database owner name for test-mode Stripe payment services.
	StripeOwner = "paystripe"
	// StripeWebhookScope is the required webhook source scope for Stripe payment events.
	StripeWebhookScope = "payments"
)

// StripeWebhookAccessSQL verifies least-privilege grants and River RLS policies
// for the dedicated paystripe_webhook role.
const StripeWebhookAccessSQL = `
    (WITH roles(login, worker, enqueue) AS (VALUES ('paystripe_webhook'::regrole, false, true))
    ` + privileges.VerifyRolesSQL + `)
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

// CheckStripe verifies that pool connects to the paystripe database, that
// app.stripe_profile contains exactly one row matching accountID in test mode
// (NOT live_mode), and that runtime roles cannot mutate app.stripe_profile.
func CheckStripe(ctx context.Context, pool *pgxpool.Pool, accountID string) error {
	return postgres.CheckAccess(ctx, pool, `SELECT current_database()=$1
        AND count(*)=1 AND bool_and(account_id=$2 AND NOT live_mode)
        AND NOT has_any_column_privilege('app.stripe_profile','INSERT,UPDATE')
        AND NOT has_table_privilege('app.stripe_profile','DELETE,TRUNCATE')
        FROM app.stripe_profile`, StripeOwner, accountID)
}

package paymentstate

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
)

const (
	Owner              = "payments"
	StripeOwner        = "paystripe"
	StripeWebhookScope = "payments"
)

func CheckStripe(ctx context.Context, pool *pgxpool.Pool, accountID string) error {
	return postgres.CheckAccess(ctx, pool, `SELECT current_database()=$1
        AND count(*)=1 AND bool_and(account_id=$2 AND NOT live_mode)
        AND NOT has_any_column_privilege('app.stripe_profile','INSERT,UPDATE')
        AND NOT has_table_privilege('app.stripe_profile','DELETE,TRUNCATE')
        FROM app.stripe_profile`, StripeOwner, accountID)
}

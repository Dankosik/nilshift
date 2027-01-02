package payworker

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/payments/paymentstate"
)

const (
	checkSettlementModeSQL = `SELECT
		count(*) = 1
		AND count(*) FILTER (WHERE mode = $1) = 1
		AND NOT has_any_column_privilege('app.settlement_mode', 'INSERT,UPDATE')
		AND NOT has_table_privilege('app.settlement_mode', 'DELETE,TRUNCATE')
		AND NOT has_any_column_privilege((current_database() || '_app')::name, 'app.settlement_mode', 'INSERT,UPDATE')
		AND NOT has_table_privilege((current_database() || '_app')::name, 'app.settlement_mode', 'DELETE,TRUNCATE')
	FROM app.settlement_mode`

	workerAccessSQL = `SELECT
		(SELECT bool_and(has_column_privilege('app.payments', col, 'SELECT'))
			FROM unnest(ARRAY[
				'payment_id', 'tenant_id', 'reservation_id', 'order_id', 'amount_minor', 'currency',
				'payment_token', 'status', 'dispatch_count', 'inquiry_count', 'uncertain_since',
				'pay_by', 'poll_until', 'decline_code', 'outcome_event_id',
				'provider_name', 'provider_charge_id', 'last_error_code', 'river_job_id', 'created_at'
			]) AS col)
		AND has_table_privilege('app.payment_disputes', 'SELECT')
		AND has_table_privilege('app.payment_disputes', 'INSERT')
		AND NOT has_any_column_privilege('app.payment_disputes', 'UPDATE')
		AND NOT has_table_privilege('app.payment_disputes', 'DELETE,TRUNCATE')
		AND (SELECT bool_and(has_column_privilege('app.payments', col, 'UPDATE'))
			FROM unnest(ARRAY[` + paymentstate.PaymentUpdateColumns + `]) AS col)`
)

func checkLocalMode(ctx context.Context, pool *pgxpool.Pool) error {
	return checkMode(ctx, pool, paymentstate.SettlementLocal)
}

// CheckEventsMode verifies that app.settlement_mode is immutable to runtime
// roles and contains exactly one row set to "events".
func CheckEventsMode(ctx context.Context, pool *pgxpool.Pool) error {
	return checkMode(ctx, pool, paymentstate.SettlementEvents)
}

func checkMode(ctx context.Context, pool *pgxpool.Pool, mode string) error {
	return jobs.CheckAccessFor(ctx, pool, "payments_settlement_mode", checkSettlementModeSQL, mode)
}

// CheckAccess verifies worker SELECT/UPDATE column privileges on app.payments
// and SELECT/INSERT privileges on app.payment_disputes.
func CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	return jobs.CheckAccessFor(ctx, pool, "payments_worker", workerAccessSQL)
}

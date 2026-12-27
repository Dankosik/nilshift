package payworker

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/paymentstate"
)

func CheckLocalMode(ctx context.Context, pool *pgxpool.Pool) error {
	return checkMode(ctx, pool, paymentstate.SettlementLocal)
}

func CheckEventsMode(ctx context.Context, pool *pgxpool.Pool) error {
	return checkMode(ctx, pool, paymentstate.SettlementEvents)
}

func CheckSettlementAccess(ctx context.Context, pool *pgxpool.Pool, events bool) error {
	mode, check := CheckLocalMode, CheckFactAccess
	if events {
		mode, check = CheckEventsMode, CheckPublicationAccess
	}
	if err := mode(ctx, pool); err != nil {
		return err
	}
	if err := CheckAccess(ctx, pool); err != nil {
		return err
	}
	return check(ctx, pool)
}

func checkMode(ctx context.Context, pool *pgxpool.Pool, mode string) error {
	return jobs.CheckAccessFor(ctx, pool, "payments_settlement_mode", `SELECT count(*) = 1 AND count(*) FILTER (WHERE mode = $1) = 1
		AND NOT has_any_column_privilege('app.settlement_mode', 'INSERT,UPDATE')
		AND NOT has_table_privilege('app.settlement_mode', 'DELETE,TRUNCATE')
		AND NOT has_any_column_privilege((current_database() || '_app')::name, 'app.settlement_mode', 'INSERT,UPDATE')
		AND NOT has_table_privilege((current_database() || '_app')::name, 'app.settlement_mode', 'DELETE,TRUNCATE')
		FROM app.settlement_mode`, mode)
}

func CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	return jobs.CheckAccessFor(ctx, pool, "payments_worker", `SELECT (SELECT bool_and(has_column_privilege('app.payments', col, 'SELECT'))
			FROM unnest(ARRAY['payment_id','tenant_id','reservation_id','order_id','amount_minor','currency',
				'payment_token','status','dispatch_count','inquiry_count','uncertain_since','pay_by','poll_until',
				'decline_code','outcome_event_id',
				'provider_name','provider_charge_id','last_error_code','river_job_id','created_at']) AS col)
		AND has_table_privilege('app.payment_disputes', 'SELECT')
		AND has_table_privilege('app.payment_disputes', 'INSERT')
		AND NOT has_any_column_privilege('app.payment_disputes', 'UPDATE')
		AND NOT has_table_privilege('app.payment_disputes', 'DELETE,TRUNCATE')
		AND (SELECT bool_and(has_column_privilege('app.payments', col, 'UPDATE'))
			FROM unnest(ARRAY['payment_token','status','dispatch_count','inquiry_count',
				'uncertain_since','poll_until','provider_name','provider_charge_id','decline_code',
				'evidence_source','outcome_event_id','last_error_code','river_job_id','finalized_at']) AS col)`)
}

func CheckFactAccess(ctx context.Context, pool *pgxpool.Pool) error {
	return jobs.CheckAccessFor(ctx, pool, "payments_fact", `SELECT has_column_privilege('app.payment_facts', 'event_id', 'SELECT')
		AND has_column_privilege('app.payment_facts', 'payment_id', 'SELECT')
		AND bool_and(has_column_privilege('app.payment_facts', col, 'INSERT'))
		FROM unnest(ARRAY['event_id','payment_id','tenant_id','reservation_id','order_id','outcome',
			'provider_name','provider_charge_id','decline_code','evidence_source','decided_at']) AS col`)
}

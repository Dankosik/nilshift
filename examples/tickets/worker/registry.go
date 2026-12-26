package worker

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/tickets/internal/export"
	"example.com/backend/internal/platform/jobs"
)

func Run(ctx context.Context, pool *pgxpool.Pool) error {
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := jobs.CheckAccess(startup, pool, `SELECT
		(SELECT bool_and(has_column_privilege('app.tickets',col,'SELECT'))
			FROM unnest(ARRAY['tenant_id','ticket_id','status','title']) AS col)
		AND has_table_privilege('app.ticket_exports','SELECT')
		AND has_column_privilege('app.ticket_members','lock_anchor','UPDATE')
		AND (SELECT bool_and(has_column_privilege('app.ticket_members',col,'SELECT'))
			FROM unnest(ARRAY['tenant_id','user_id','active','can_export']) AS col)
		AND (SELECT bool_and(has_column_privilege('app.ticket_exports',col,'UPDATE'))
			FROM unnest(ARRAY['generation','lease_until','status','snapshot_at','finalized_at',
				'expires_at','result_bytes','size_bytes','cleaned_at','failure_code']) AS col)`); err != nil {
		return err
	}
	const concurrency = 2
	r := jobs.NewRegistry()
	r.SetStopBudget(jobs.DefaultJobTimeout+time.Second, jobs.DefaultJobTimeout+3*time.Second)
	jobs.Register(r, export.Queue, concurrency, &Generate{Pool: pool})
	jobs.Register(r, export.Queue, concurrency, &Reconcile{Pool: pool})
	jobs.RegisterPeriodic[export.ReconcileArgs](r, export.Queue, 15*time.Second)
	return jobs.Run(ctx, pool, r)
}

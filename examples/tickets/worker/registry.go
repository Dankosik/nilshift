package worker

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/tickets/internal/export"
	"example.com/backend/internal/platform/exportjob"
	"example.com/backend/internal/platform/exportworker"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/proc"
)

const BatchSize = 32

func Exports(pool *pgxpool.Pool) exportworker.Workers[export.GenerateArgs, export.ReconcileArgs, export.Filter] {
	return exportworker.Workers[export.GenerateArgs, export.ReconcileArgs, export.Filter]{
		Pool:    pool,
		Profile: export.Profile(), Concurrency: 2, BatchSize: BatchSize, Every: 15 * time.Second,
		Snapshot: snapshot(pool),
		LockPermission: func(ctx context.Context, tx pgx.Tx, actor exportjob.Actor, _ export.Filter) (bool, error) {
			return export.LockAccess(ctx, tx, actor)
		},
	}
}

func CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	return jobs.CheckAccess(ctx, pool, `SELECT
		(SELECT bool_and(has_column_privilege('app.tickets',col,'SELECT'))
			FROM unnest(ARRAY['tenant_id','ticket_id','status','title']) AS col)
		AND has_table_privilege('app.ticket_exports','SELECT')
		AND has_column_privilege('app.ticket_members','lock_anchor','UPDATE')
		AND (SELECT bool_and(has_column_privilege('app.ticket_members',col,'SELECT'))
			FROM unnest(ARRAY['tenant_id','user_id','active','can_export']) AS col)
		AND (SELECT bool_and(has_column_privilege('app.ticket_exports',col,'UPDATE'))
			FROM unnest(ARRAY['generation','lease_until','status','snapshot_at','finalized_at',
				'expires_at','result_bytes','size_bytes','cleaned_at','failure_code']) AS col)`)
}

func Assemble(ctx context.Context, pool *pgxpool.Pool, _ jobs.Config, _ *proc.Scope) (*jobs.Registry, error) {
	r := jobs.NewRegistry()
	if err := Exports(pool).Register(ctx, r); err != nil {
		return nil, err
	}
	return r, nil
}

package worker

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/exports/exportjob"
	"example.com/backend/internal/platform/exports/exportworker"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/tests/integration/tickets/internal/export"
)

func Exports(pool *pgxpool.Pool) exportworker.Workers[export.Filter] {
	return exportworker.Workers[export.Filter]{
		Pool:     pool,
		Profile:  export.Profile(),
		Snapshot: exportworker.PostgresSnapshot(pool, exportworker.CSV(writeTickets)),
		LockPermission: func(ctx context.Context, tx pgx.Tx, actor exportjob.Actor, _ export.Filter) (bool, error) {
			return export.LockAccess(ctx, tx, actor)
		},
	}
}

func CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	return jobs.CheckAccess(ctx, pool, `SELECT
		(SELECT bool_and(has_column_privilege('app.tickets',col,'SELECT'))
			FROM unnest(ARRAY['tenant_id','ticket_id','status','title']) AS col)
		AND has_column_privilege('app.ticket_members','lock_anchor','UPDATE')
		AND (SELECT bool_and(has_column_privilege('app.ticket_members',col,'SELECT'))
			FROM unnest(ARRAY['tenant_id','user_id','active','can_export']) AS col)`)
}

func Assemble(_ context.Context, pool *pgxpool.Pool, _ jobs.Config, _ *proc.Scope) (*jobs.Registry, error) {
	r := jobs.NewRegistry()
	if err := Exports(pool).Register(r); err != nil {
		return nil, err
	}
	return r, nil
}

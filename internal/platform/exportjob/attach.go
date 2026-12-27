package exportjob

import (
	"context"
	"encoding/json/v2"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/strict"
)

type (
	Submit[T any] func(ctx context.Context, tx pgx.Tx, id string, actor Actor, filter T) error
	Insert[T any] func(ctx context.Context, tx pgx.Tx, id string, jobID int64, actor Actor, version int64, filter T) error
)

func Attach[T any](life *proc.Scope, pool *pgxpool.Pool, p Profile[T]) (Submit[T], error) {
	const access = `has_table_privilege('app.export_runs','SELECT')
 AND (SELECT bool_and(has_column_privilege('app.export_runs',col,'INSERT'))
 FROM unnest(ARRAY['export_id','tenant_id','user_id','intent_version','input','river_job_id']) col)`
	return AttachWithInsert[GenerateArgs](life, pool, p, access, func(ctx context.Context, tx pgx.Tx, id string, jobID int64, actor Actor, version int64, filter T) error {
		raw, err := json.Marshal(input[T]{filter, p.Lifetime.Microseconds()})
		if err != nil || len(raw) > maxInputBytes {
			return postgres.ErrTarget
		}
		tag, err := tx.Exec(ctx, `INSERT INTO app.export_runs
 (export_id,tenant_id,user_id,intent_version,input,river_job_id)
 VALUES ($1,$2,$3,$4,$5,$6)`, id, actor.TenantID, actor.UserID, version, raw, jobID)
		if err == nil && tag.RowsAffected() != 1 {
			return postgres.ErrTarget
		}
		return err
	})
}

func AttachWithInsert[A GenerateJobArgs, T any](life *proc.Scope, pool *pgxpool.Pool, p Profile[T], access string, insert Insert[T]) (Submit[T], error) {
	if pool == nil || !p.Valid() || access == "" || insert == nil {
		return nil, proc.ErrRegistration
	}
	client, err := enqueue.NewInserter()
	if err != nil {
		return nil, err
	}
	if err := life.Require(func(ctx context.Context) error {
		start := time.Now()
		err := postgres.CheckAccess(ctx, pool, "SELECT "+enqueue.InsertAccess+" AND ("+access+")")
		observer := postgres.Observer{Pool: pool, Message: "export producer"}
		return observer.Observe(ctx, "export_producer_access", start, err)
	}); err != nil {
		return nil, err
	}
	return func(ctx context.Context, tx pgx.Tx, id string, actor Actor, filter T) error {
		if !strict.ValidUUID(id) || !strict.ValidUUID(actor.TenantID) || !strict.ValidUUID(actor.UserID) || !p.Validate(filter) {
			return postgres.ErrTarget
		}
		inserted, err := client.InsertTx(ctx, tx, A(GenerateArgs{ExportID: id}), &river.InsertOpts{Queue: p.Queue})
		if err != nil {
			return err
		}
		return insert(ctx, tx, id, inserted.Job.ID, actor, p.Version, filter)
	}, nil
}

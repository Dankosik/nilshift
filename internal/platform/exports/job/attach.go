package exportjob

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/exports/internal/schema"
	"example.com/backend/internal/platform/jobs/producer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
)

// Submit inserts a pending export run and its River generation job inside the
// caller-supplied transaction tx.
type Submit[T any] func(ctx context.Context, tx pgx.Tx, id string, actor Actor, filter T) error

// Attach registers export-producer access checks on life and returns a Submit
// function for callers that own their own transaction boundary.
func Attach[T any](life *proc.Scope, pool *pgxpool.Pool, p Profile[T]) (Submit[T], error) {
	insert, err := attach(life, pool, p)
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, tx pgx.Tx, id string, actor Actor, filter T) error {
		return insert(ctx, tx, id, actor, filter, nil)
	}, nil
}

type insertRun[T any] func(context.Context, pgx.Tx, string, Actor, T, *request) error

func attach[T any](life *proc.Scope, pool *pgxpool.Pool, p Profile[T]) (insertRun[T], error) {
	const access = `has_table_privilege('app.export_runs','SELECT')
 AND (SELECT bool_and(has_column_privilege('app.export_runs',col,'INSERT'))
 FROM unnest(ARRAY[` + schema.ProducerInsertColumns + `]) col)`
	if pool == nil || !p.Valid() {
		return nil, proc.ErrRegistration
	}
	db := postgres.Observer{Pool: pool, Message: "export producer"}
	client, err := producer.AttachWithAccess(life, db, "export_producer_access", access)
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, tx pgx.Tx, id string, actor Actor, filter T, req *request) error {
		if !validRunKey(id, actor) || !p.Validate(filter) {
			return postgres.ErrTarget
		}
		raw, err := p.encode(filter, req)
		if err != nil {
			return err
		}
		inserted, err := client.InsertTx(ctx, tx, GenerateArgs{ExportID: id}, &river.InsertOpts{Queue: p.Queue})
		if err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `INSERT INTO app.export_runs
 (export_id,tenant_id,user_id,intent_version,input,river_job_id)
 VALUES ($1,$2,$3,$4,$5,$6)`, id, actor.TenantID, actor.UserID, p.IntentVersion, raw, inserted.Job.ID)
		if err == nil && tag.RowsAffected() != 1 {
			return postgres.ErrTarget
		}
		return err
	}, nil
}

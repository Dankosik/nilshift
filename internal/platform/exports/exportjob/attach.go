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

const (
	producerAccessSQL = `has_table_privilege('app.export_runs', 'SELECT')
		AND (SELECT bool_and(has_column_privilege('app.export_runs', col, 'INSERT'))
			FROM unnest(ARRAY[` + schema.ProducerInsertColumns + `]) AS col)`

	insertRunSQL = `INSERT INTO app.export_runs
		(export_id, tenant_id, user_id, intent_version, input, river_job_id)
		VALUES ($1, $2, $3, $4, $5, $6)`
)

// Submit inserts a pending export run and its River generation job inside the
// caller-supplied transaction tx.
type Submit[T any] func(ctx context.Context, tx pgx.Tx, id string, actor Actor, filter T) error

// Attach registers export-producer access checks on life and returns a Submit
// function for callers that own their own transaction boundary.
func Attach[T any](life *proc.Scope, pool *pgxpool.Pool, p Profile[T]) (Submit[T], error) {
	writer, err := attachWriter(life, pool, p)
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, tx pgx.Tx, id string, actor Actor, filter T) error {
		return writer.insert(ctx, tx, id, actor, filter, nil)
	}, nil
}

type runWriter[T any] struct {
	client  *river.Client[pgx.Tx]
	profile Profile[T]
}

func attachWriter[T any](life *proc.Scope, pool *pgxpool.Pool, p Profile[T]) (runWriter[T], error) {
	if pool == nil || !p.Valid() {
		return runWriter[T]{}, proc.ErrRegistration
	}
	db := postgres.Observer{Pool: pool, Message: "export producer"}
	client, err := producer.AttachWithAccess(life, db, "export_producer_access", producerAccessSQL)
	if err != nil {
		return runWriter[T]{}, err
	}
	return runWriter[T]{client: client, profile: p}, nil
}

func (w runWriter[T]) insert(ctx context.Context, tx pgx.Tx, id string, actor Actor, filter T, req *requestBinding) error {
	if tx == nil || !validRunKey(id, actor) || !w.profile.Validate(filter) {
		return postgres.ErrTarget
	}
	raw, err := w.profile.encode(filter, req)
	if err != nil {
		return err
	}
	inserted, err := w.client.InsertTx(ctx, tx, GenerateArgs{ExportID: id}, &river.InsertOpts{Queue: w.profile.Queue})
	if err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, insertRunSQL, id, actor.TenantID, actor.UserID, w.profile.IntentVersion, raw, inserted.Job.ID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return postgres.ErrTarget
	}
	return nil
}

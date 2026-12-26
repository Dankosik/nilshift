package worker

import (
	"bytes"
	"context"
	"encoding/csv"
	"errors"
	"log/slog"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/examples/tickets/internal/export"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
)

type Generate struct {
	river.WorkerDefaults[export.GenerateArgs]
	Pool *pgxpool.Pool
}

func (w *Generate) ValidateWorker() error {
	if w == nil || w.Pool == nil {
		return jobs.ErrRegistry
	}
	return nil
}

type attempt struct {
	exportID                 string
	jobID                    int64
	generation               int64
	tenantID, userID, status string
}

func (w *Generate) Work(ctx context.Context, job *river.Job[export.GenerateArgs]) error {
	if err := w.ValidateWorker(); err != nil {
		return err
	}
	work, stop := postgres.WorkContext(ctx, 2*time.Second)
	defer stop()
	a := attempt{exportID: job.Args.ExportID, jobID: job.ID}
	err := postgres.Transact(work, w.Pool, func(tx pgx.Tx) error {
		return a.claim(work, tx, job)
	})
	if err != nil || a.generation == 0 {
		return w.resolve(ctx, a, err)
	}
	result, err := a.snapshot(work, w.Pool)
	if err != nil {
		return err
	}
	err = postgres.Transact(ctx, w.Pool, func(tx pgx.Tx) error {
		return a.publish(ctx, tx, result)
	})
	if errors.Is(err, errSuperseded) || errors.Is(err, errExpired) {
		slog.WarnContext(ctx, "ticket export publication rejected", "reason", err.Error(), "job_id", a.jobID, "generation", a.generation)
		if errors.Is(err, errSuperseded) {
			return nil
		}
	}
	return w.resolve(ctx, a, err)
}

func (a *attempt) claim(ctx context.Context, tx pgx.Tx, job *river.Job[export.GenerateArgs]) error {
	err := tx.QueryRow(ctx, `SELECT tenant_id,user_id,filter_status FROM app.ticket_exports
		WHERE export_id=$1 AND river_job_id=$2 AND status='pending' FOR UPDATE`, a.exportID, a.jobID).
		Scan(&a.tenantID, &a.userID, &a.status)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	err = tx.QueryRow(ctx, `UPDATE app.ticket_exports e
		SET generation=generation+1,lease_until=clock_timestamp()+@lease::interval
		WHERE e.export_id=@id AND EXISTS (
			SELECT FROM app.river_job j WHERE j.id=e.river_job_id
				AND j.kind=@kind AND j.queue=@queue AND j.args=jsonb_build_object('export_id',e.export_id)
				AND j.state='running' AND j.attempt=@attempt AND j.attempted_at=@at AND j.attempted_by=@by
			FOR UPDATE)
		RETURNING generation`, pgx.StrictNamedArgs{
		"id": a.exportID, "lease": jobs.DefaultJobTimeout, "kind": job.Args.Kind(), "queue": export.Queue,
		"attempt": job.Attempt, "at": job.AttemptedAt, "by": job.AttemptedBy,
	}).Scan(&a.generation)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	return err
}

type outcome struct {
	data    []byte
	at      *time.Time
	failure string
}

func (a *attempt) snapshot(ctx context.Context, pool *pgxpool.Pool) (outcome, error) {
	rows, err := pool.Query(ctx, `SELECT statement_timestamp(),t.ticket_id,t.title
		FROM app.ticket_members m LEFT JOIN app.tickets t ON t.tenant_id=m.tenant_id AND t.status=$3
		WHERE m.tenant_id=$1 AND m.user_id=$2 AND m.active AND m.can_export
		ORDER BY t.ticket_id`, a.tenantID, a.userID, a.status)
	if err != nil {
		return outcome{}, err
	}
	defer rows.Close()
	buf := bytes.NewBufferString(export.CSVHeader)
	writer := csv.NewWriter(buf)
	var at time.Time
	for rows.Next() {
		var id *int64
		var title *string
		if err := rows.Scan(&at, &id, &title); err != nil {
			return outcome{}, err
		}
		if id == nil {
			continue
		}
		if err := writer.Write([]string{strconv.FormatInt(*id, 10), a.status, *title}); err != nil {
			return outcome{}, err
		}
		writer.Flush()
		if err := writer.Error(); err != nil {
			return outcome{}, err
		}
		if buf.Len() > export.MaxCSVBytes {
			return outcome{failure: "result_too_large"}, nil
		}
	}
	if err := rows.Err(); err != nil {
		return outcome{}, err
	}
	if at.IsZero() {
		return outcome{failure: "access_revoked"}, nil
	}
	return outcome{data: buf.Bytes(), at: &at}, nil
}

var (
	errExpired    = errors.New("lease_expired")
	errSuperseded = errors.New("superseded")
)

func (a *attempt) publish(ctx context.Context, tx pgx.Tx, result outcome) error {
	var current bool
	if err := tx.QueryRow(ctx, `SELECT status='pending' AND generation=$3 FROM app.ticket_exports
		WHERE export_id=$1 AND river_job_id=$2 FOR UPDATE`, a.exportID, a.jobID, a.generation).Scan(&current); err != nil {
		return err
	}
	if !current {
		return errSuperseded
	}
	allowed, err := export.LockAccess(ctx, tx, a.tenantID, a.userID)
	if err != nil {
		return err
	}
	if !allowed {
		result = outcome{failure: "access_revoked"}
	}
	tag, err := tx.Exec(ctx, `WITH decision AS (SELECT clock_timestamp() AS ts)
		UPDATE app.ticket_exports SET
			status=CASE WHEN @failure::text='' THEN 'succeeded' ELSE 'failed' END,
			failure_code=NULLIF(@failure,''),lease_until=NULL,finalized_at=ts,
			result_bytes=@data::bytea,size_bytes=octet_length(@data::bytea),snapshot_at=@snapshot,
			expires_at=CASE WHEN @failure='' THEN ts+@ttl::interval END
		FROM decision WHERE export_id=@id AND river_job_id=@job AND generation=@generation
			AND status='pending' AND lease_until>ts`, pgx.StrictNamedArgs{
		"failure": result.failure, "data": result.data, "snapshot": result.at, "ttl": export.ResultTTL,
		"id": a.exportID, "job": a.jobID, "generation": a.generation,
	})
	if err == nil && tag.RowsAffected() == 0 {
		return errExpired
	}
	return err
}

func (w *Generate) resolve(ctx context.Context, a attempt, err error) error {
	if errors.Is(err, postgres.ErrCommitUnknown) {
		slog.WarnContext(ctx, "ticket export commit unconfirmed", "reason", "job_commit_unknown", "job_id", a.jobID, "generation", a.generation)
	} else if !errors.Is(err, errExpired) {
		return err
	}
	read, stop := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer stop()
	var pending bool
	if readErr := w.Pool.QueryRow(read, `SELECT status='pending' AND generation <= $3 FROM app.ticket_exports
		WHERE export_id=$1 AND river_job_id=$2 FOR UPDATE`, a.exportID, a.jobID, a.generation).Scan(&pending); readErr != nil {
		return errors.Join(err, readErr)
	}
	if pending {
		return err
	}
	return nil
}

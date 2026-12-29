package expiryworker

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/messaging/orders/internal/expiry"
)

type Worker struct {
	river.WorkerDefaults[expiry.DraftExpiryCheck]
	Pool *pgxpool.Pool
}

type reasonError string

func (e reasonError) Error() string     { return string(e) }
func (e reasonError) JobReason() string { return string(e) }

const (
	errFailure   reasonError = "expiry_failed"
	errReconcile reasonError = "expiry_reconciliation_required"
)

func (w *Worker) ValidateWorker() error {
	if w == nil || w.Pool == nil {
		return jobs.ErrRegistry
	}
	return nil
}

func (w *Worker) CheckPermissions(ctx context.Context) error {
	if w == nil || w.Pool == nil {
		return jobs.ErrAccess
	}
	err := jobs.CheckAccess(ctx, w.Pool, `SELECT has_column_privilege('app.order_draft', 'tenant_id', 'SELECT')
		AND has_column_privilege('app.order_draft', 'draft_id', 'SELECT')
		AND has_column_privilege('app.order_draft', 'status', 'SELECT')
		AND has_column_privilege('app.order_draft', 'revision', 'SELECT')
		AND has_column_privilege('app.order_draft', 'expires_at', 'SELECT')
		AND has_column_privilege('app.order_draft', 'status', 'UPDATE')
		AND has_column_privilege('app.order_draft', 'revision', 'UPDATE')
		AND `+enqueue.InsertAccess)
	return jobs.RequiredAccessError(err)
}

func (w *Worker) Work(ctx context.Context, job *river.Job[expiry.DraftExpiryCheck]) error {
	if err := w.ValidateWorker(); err != nil {
		return err
	}
	err := jobs.CompleteLocal(ctx, w.Pool, job, expire, confirmExpiry)
	switch {
	case err == nil, errors.Is(err, expiry.ErrSchedule), errors.Is(err, errReconcile):
		return err
	case errors.Is(err, postgres.ErrCommitUnknown):
		return errReconcile
	default:
		return preCommitError(ctx, err)
	}
}

func confirmExpiry(ctx context.Context, tx pgx.Tx, check expiry.DraftExpiryCheck) (bool, error) {
	var confirmed bool
	err := tx.QueryRow(ctx, `SELECT EXISTS (
		SELECT FROM app.order_draft WHERE tenant_id=$1 AND draft_id=$2 AND revision >= $3
	)`, check.TenantID, check.DraftID, check.Revision).Scan(&confirmed)
	return confirmed, err
}

func preCommitError(ctx context.Context, err error) error {
	if ctx.Err() == context.Canceled && errors.Is(err, context.Canceled) {
		return context.Canceled
	}
	return errFailure
}

func expire(ctx context.Context, tx pgx.Tx, check expiry.DraftExpiryCheck) error {
	if tx == nil {
		return errFailure
	}
	if check.Revision < 1 {
		return errReconcile
	}
	tag, err := tx.Exec(ctx, `UPDATE app.order_draft SET status='expired', revision=revision+1
		WHERE tenant_id=$1 AND draft_id=$2 AND revision=$3 AND status='draft' AND expires_at <= now()`,
		check.TenantID, check.DraftID, check.Revision)
	if err != nil {
		return preCommitError(ctx, err)
	}
	if tag.RowsAffected() == 1 {
		return nil
	}
	var status string
	var revision int64
	var deadline time.Time
	err = tx.QueryRow(ctx, `SELECT status, revision, expires_at FROM app.order_draft
		WHERE tenant_id=$1 AND draft_id=$2 FOR UPDATE`, check.TenantID, check.DraftID).
		Scan(&status, &revision, &deadline)
	if errors.Is(err, pgx.ErrNoRows) {
		return errReconcile
	}
	if err != nil {
		return preCommitError(ctx, err)
	}
	if revision < check.Revision {
		return errReconcile
	}
	switch status {
	case "cancelled", "expired":
		return nil
	case "draft":
		if revision == check.Revision {
			client, err := river.ClientFromContextSafely[pgx.Tx](ctx)
			if err != nil {
				return expiry.ErrSchedule
			}
			return expiry.Schedule(ctx, tx, client, check, deadline)
		}
		check.Revision = revision
		var covered bool
		err = tx.QueryRow(ctx, `SELECT EXISTS (
			SELECT FROM app.river_job WHERE queue=$1 AND kind=$2
				AND args @> $3::jsonb AND args=$3::jsonb
				AND state IN ('scheduled','available','running','retryable')
		)`, expiry.Queue, check.Kind(), check).Scan(&covered)
		if err != nil {
			return preCommitError(ctx, err)
		}
		if covered {
			return nil
		}
	}
	return errReconcile
}

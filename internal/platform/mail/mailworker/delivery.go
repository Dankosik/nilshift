package mailworker

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/mail"
	"example.com/backend/internal/platform/mail/internal/privileges"
	"example.com/backend/internal/platform/mail/internal/reason"
	"example.com/backend/internal/platform/mail/mailenqueue"
	"example.com/backend/internal/platform/mail/mailstate"
	"example.com/backend/internal/platform/service/strict"
)

const (
	readDelivery = `SELECT delivery_key, source_kind, source_id, template_name, template_version,
	created_at, send_by, status, statement_timestamp()
	FROM app.mail_deliveries WHERE delivery_id = $1`

	maxCancelReasonBytes = 64
)

// CheckAccess verifies worker SELECT and UPDATE privileges on app.mail_deliveries.
func CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	return jobs.CheckAccessFor(ctx, pool, "mail_delivery", `SELECT has_table_privilege('app.mail_deliveries', 'SELECT')
		AND NOT EXISTS (`+readDelivery+` LIMIT 0)
		AND (SELECT bool_and(has_column_privilege('app.mail_deliveries', col, 'UPDATE'))
			FROM unnest(ARRAY[`+privileges.DeliveryUpdateColumns+`]) AS col)`, nil)
}

type deliveryRow struct {
	status      mailstate.Status
	delivery    Delivery
	dbSendBy    time.Time
	localSendBy time.Time
}

func (row deliveryRow) canPrepare(now time.Time) bool {
	return row.status == mailstate.Pending && now.Before(row.localSendBy)
}

func (row deliveryRow) finishTx(ctx context.Context, tx pgx.Tx, job *river.Job[mailenqueue.Args]) error {
	if row.status == mailstate.Pending {
		return cancelTx(ctx, tx, job, expiredReason)
	}
	return enqueue.CompleteTx(ctx, tx, job)
}

func (w *Worker) loadDelivery(ctx context.Context, db mailstate.RowQuerier, query, id string) (deliveryRow, error) {
	delivery := Delivery{ID: id}
	var status mailstate.Status
	var created, dbSendBy, dbStatementStart time.Time
	queryStart := time.Now()
	err := db.QueryRow(ctx, query, id).Scan(
		&delivery.DeliveryKey, &delivery.SourceKind, &delivery.SourceID, &delivery.Template.Name, &delivery.Template.Version,
		&created, &dbSendBy, &status, &dbStatementStart,
	)
	if err != nil {
		return deliveryRow{}, err
	}
	dbSendBy = w.sendBy(created, dbSendBy)
	return deliveryRow{
		delivery:    delivery,
		status:      status,
		dbSendBy:    dbSendBy,
		localSendBy: queryStart.Add(dbSendBy.Sub(dbStatementStart)),
	}, nil
}

func (w *Worker) sendBy(created, deadline time.Time) time.Time {
	if w.MaxDeliveryAge > 0 && created.Add(w.MaxDeliveryAge).Before(deadline) {
		return created.Add(w.MaxDeliveryAge)
	}
	return deadline
}

func recordSentTx(ctx context.Context, tx pgx.Tx, deliveryID string, jobID int64, r mail.Receipt) error {
	tag, err := tx.Exec(ctx, `UPDATE app.mail_deliveries
		SET status = 'sent', provider_name = $2, provider_message_id = $3,
			attempt_count = attempt_count + 1, last_error_code = NULL,
			river_job_id = $4, finalized_at = now()
		WHERE delivery_id = $1 AND status = 'pending'`,
		deliveryID, r.Provider, r.MessageID, jobID)
	if err == nil && tag.RowsAffected() != 1 {
		return jobs.ErrAttempt
	}
	return err
}

func cancelTx(ctx context.Context, tx pgx.Tx, job *river.Job[mailenqueue.Args], reason string) error {
	if !strict.CleanBounded(reason, maxCancelReasonBytes) {
		reason = ""
	}
	if _, err := tx.Exec(ctx, `UPDATE app.mail_deliveries
		SET status = 'cancelled', last_error_code = NULLIF($2, ''), river_job_id = $3, finalized_at = now()
		WHERE delivery_id = $1 AND status = 'pending'`,
		job.Args.DeliveryID, reason, job.ID); err != nil {
		return err
	}
	if err := jobs.LockAttempt(ctx, tx, job.JobRow, rivertype.JobStateRunning); err != nil {
		return err
	}
	return enqueue.CompleteTx(ctx, tx, job)
}

func failTx(ctx context.Context, tx pgx.Tx, job *river.Job[mailenqueue.Args], code reason.Error) error {
	_, err := tx.Exec(ctx, `UPDATE app.mail_deliveries
		SET status = 'failed', attempt_count = attempt_count + 1,
			last_error_code = $2, river_job_id = $3, finalized_at = now()
		WHERE delivery_id = $1 AND status = 'pending'`,
		job.Args.DeliveryID, code.Error(), job.ID)
	if err != nil {
		return err
	}
	return jobs.LockAttempt(ctx, tx, job.JobRow, rivertype.JobStateRunning)
}

func recordAttemptTx(ctx context.Context, tx pgx.Tx, job *river.Job[mailenqueue.Args], code reason.Error) error {
	_, err := tx.Exec(ctx, `UPDATE app.mail_deliveries
		SET attempt_count = attempt_count + 1, last_error_code = $2, river_job_id = $3
		WHERE delivery_id = $1 AND status = 'pending'`,
		job.Args.DeliveryID, code.Error(), job.ID)
	if err != nil {
		return err
	}
	return jobs.LockAttempt(ctx, tx, job.JobRow, rivertype.JobStateRunning)
}

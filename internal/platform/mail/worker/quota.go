package mailworker

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/mail"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
)

func ResumeQuotaTx(ctx context.Context, tx pgx.Tx, deliveryID string, expectedAttempts int64) (bool, error) {
	var jobID int64
	err := tx.QueryRow(ctx, `SELECT j.id
		FROM app.mail_deliveries d JOIN app.river_job j ON j.id=d.river_job_id
		WHERE d.delivery_id=$1 AND d.attempt_count=$2 AND d.status='pending'
			AND d.last_error_code IN ($3,$4) AND d.send_by > clock_timestamp()
			AND j.kind=$5 AND j.queue=$6 AND j.args->>'delivery_id'=d.delivery_id::text
			AND j.state='scheduled' AND j.attempt < j.max_attempts
			AND (j.metadata->>'mail_quota_not_before_us')::bigint <= extract(epoch FROM clock_timestamp()) * 1000000
		FOR UPDATE OF d,j`, deliveryID, expectedAttempts, mail.ErrDailyQuota.Error(), mail.ErrMonthlyQuota.Error(),
		mailenqueue.Kind, mailenqueue.Queue).Scan(&jobID)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	client, err := enqueue.NewInserter()
	if err != nil {
		return false, err
	}
	_, err = client.JobRetryTx(ctx, tx, jobID)
	return err == nil, err
}

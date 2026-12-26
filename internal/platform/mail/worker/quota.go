package mailworker

import (
	"context"
	"encoding/json/v2"
	"errors"
	"math/rand/v2"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/mail"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
)

type quotaHold struct {
	WakeAt    time.Time `json:"quota_wake_at"`
	NotBefore time.Time `json:"quota_not_before"`
}

func quotaWake(now, deadline time.Time, limit *mail.RateLimitError) time.Time {
	if limit.QuotaResetAt.IsZero() && limit.RetryAfter <= 0 {
		return deadline
	}
	wake := now.Add(max(time.Second, limit.RetryAfter, limit.QuotaResetAt.Sub(now)))
	if !wake.Before(deadline) {
		return deadline
	}
	window := min(30*time.Second, deadline.Sub(wake)/2)
	if window <= 0 {
		return wake
	}
	return wake.Add(window - rand.N(window/2+1)) //nolint:gosec // G404: non-security retry jitter
}

func (w *Worker) checkQuotaHold(ctx context.Context, job *river.Job[mailenqueue.Args]) error {
	output := job.Output()
	if len(output) == 0 {
		return nil
	}
	var hold quotaHold
	if err := json.Unmarshal(output, &hold); err != nil {
		return err
	}
	if hold.WakeAt.IsZero() {
		return nil
	}
	var deadline, now time.Time
	err := w.Pool.QueryRow(ctx, `SELECT send_by, clock_timestamp() FROM app.mail_deliveries
		WHERE delivery_id=$1 AND status='pending' AND river_job_id=$2`, job.Args.DeliveryID, job.ID).Scan(&deadline, &now)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if deadline.Before(hold.WakeAt) {
		hold.WakeAt = deadline
	}
	if now.Before(hold.WakeAt) {
		return river.JobSnooze(max(time.Until(hold.WakeAt), hold.WakeAt.Sub(now)))
	}
	return nil
}

func ResumeQuotaTx(ctx context.Context, tx pgx.Tx, deliveryID string, expectedAttempts int64) (bool, error) {
	var jobID int64
	err := tx.QueryRow(ctx, `SELECT j.id
		FROM app.mail_deliveries d JOIN app.river_job j ON j.id=d.river_job_id
		WHERE d.delivery_id=$1 AND d.attempt_count=$2 AND d.status='pending'
			AND d.last_error_code IN ($3,$4) AND d.send_by > clock_timestamp()
			AND j.kind=$5 AND j.queue=$6 AND j.args->>'delivery_id'=d.delivery_id::text
			AND j.state='scheduled' AND j.attempt < j.max_attempts
			AND (j.metadata #>> '{output,quota_not_before}')::timestamptz <= clock_timestamp()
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
	if _, err := client.JobUpdateTx(ctx, tx, jobID, &river.JobUpdateParams{Output: struct{}{}}); err != nil {
		return false, err
	}
	_, err = client.JobRetryTx(ctx, tx, jobID)
	return err == nil, err
}

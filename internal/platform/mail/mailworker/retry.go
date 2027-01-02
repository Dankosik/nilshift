package mailworker

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail"
	"example.com/backend/internal/platform/mail/internal/reason"
	"example.com/backend/internal/platform/mail/mailenqueue"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/ctxerr"
)

const inProgressDelay = 30 * time.Second

// NextRetry implements river.Worker's custom retry schedule, returning the
// computed provider rate-limit or quota wake time when in the future.
func (*Worker) NextRetry(job *river.Job[mailenqueue.Args]) time.Time {
	if !job.Args.RetryAt.After(time.Now()) {
		return time.Time{}
	}
	return job.Args.RetryAt
}

func (w *Worker) handleSendError(ctx context.Context, job *river.Job[mailenqueue.Args], row *readyDelivery, sendErr error) error {
	if ctxerr.Canceled(ctx, sendErr) {
		return context.Canceled
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), persistTimeout)
	defer cancel()

	code := safeReason(sendErr, mail.ErrRetryable)
	inProgress := errors.Is(sendErr, mail.ErrInProgress)
	var delay time.Duration
	var reset *mail.RateLimitError
	switch limit, _ := errors.AsType[*mail.RateLimitError](sendErr); {
	case errors.Is(sendErr, mail.ErrPermanent):
		code = mail.ErrPermanent
	case inProgress:
		delay = inProgressDelay
	case limit != nil && !limit.QuotaResetAt.IsZero():
		reset = limit
		job.Args.RetryAt = resetWake(time.Now(), row.deadline(), limit)
	case limit != nil && limit.RetryAfter > 0:
		now := time.Now()
		remaining := max(0, row.deadline().Sub(now))
		job.Args.RetryAt = now.Add(min(limit.RetryAfter, remaining))
		if limit.Kind == mail.RequestRate {
			delay = limit.RetryAfter
		}
	}

	attempt, err := w.recordSendFailure(ctx, job, code, inProgress)
	if err != nil {
		if errors.Is(err, jobs.ErrAttempt) {
			job.Args.RetryAt = time.Time{}
		}
		return err
	}
	switch {
	case attempt.status == "failed":
		return river.JobCancel(mail.ErrPermanent)
	case attempt.status != "pending":
		return nil
	case reset != nil || delay > 0:
		return river.JobSnooze(row.retryDelay(attempt, delay, reset))
	default:
		return code
	}
}

type sendAttempt struct {
	status string
	count  int64
	sendBy time.Time
	dbNow  time.Time
}

func (w *Worker) recordSendFailure(ctx context.Context, job *river.Job[mailenqueue.Args], code reason.Error, inProgress bool) (sendAttempt, error) {
	lastError := code.Error()
	if inProgress {
		lastError = mail.ErrInProgress.Error()
	}
	var attempt sendAttempt
	err := postgres.Transact(ctx, w.Pool, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx, `UPDATE app.mail_deliveries SET
			attempt_count=attempt_count+1, river_job_id=$2,
			last_error_code=CASE WHEN status='pending' THEN $3 ELSE last_error_code END,
			status=CASE WHEN status='pending' AND $4 THEN 'failed' ELSE status END,
			finalized_at=CASE WHEN status='pending' AND $4 THEN now() ELSE finalized_at END
			WHERE delivery_id=$1
			RETURNING status, attempt_count, send_by, clock_timestamp()`,
			job.Args.DeliveryID, job.ID, lastError, code == mail.ErrPermanent).
			Scan(&attempt.status, &attempt.count, &attempt.sendBy, &attempt.dbNow)
		if err != nil {
			return err
		}
		return jobs.LockAttempt(ctx, tx, job.JobRow, rivertype.JobStateRunning)
	})
	return attempt, err
}

func (r readyDelivery) retryDelay(attempt sendAttempt, delay time.Duration, reset *mail.RateLimitError) time.Duration {
	now := time.Now()
	remaining := min(r.dbSendBy.Sub(attempt.dbNow), attempt.sendBy.Sub(attempt.dbNow))
	if limit := r.prepared.sourceSendDeadline; !limit.IsZero() {
		remaining = min(remaining, limit.Sub(now))
	}
	if reset != nil {
		return max(0, resetWake(now, now.Add(remaining), reset).Sub(now))
	}
	backoff := time.Second << min(attempt.count-1, 4)
	return max(0, min(max(delay, backoff), remaining))
}

func resetWake(now, deadline time.Time, limit *mail.RateLimitError) time.Time {
	wake := now.Add(max(time.Second, limit.RetryAfter, limit.QuotaResetAt.Sub(now)))
	if !wake.Before(deadline) {
		return deadline
	}
	window := min(30*time.Second, deadline.Sub(wake)/2)
	return wake.Add(window - rand.N(window/2+1)) //nolint:gosec // G404: non-security retry jitter
}

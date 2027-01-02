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
	"example.com/backend/internal/platform/mail/mailstate"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/ctxerr"
)

const (
	inProgressDelay      = 30 * time.Second
	maxRetryBackoffShift = 4
	minQuotaResetDelay   = time.Second
	maxQuotaJitterWindow = 30 * time.Second
)

// NextRetry implements river.Worker's custom retry schedule, returning the
// computed provider rate-limit or quota wake time when in the future.
func (*Worker) NextRetry(job *river.Job[mailenqueue.Args]) time.Time {
	if job == nil || !job.Args.RetryAt.After(time.Now()) {
		return time.Time{}
	}
	return job.Args.RetryAt
}

type sendFailure struct {
	code          reason.Error
	lastErrorCode string
	permanent     bool
	snoozeDelay   time.Duration
	quotaReset    *mail.RateLimitError
	fallbackRetry time.Time
}

func (f sendFailure) shouldSnooze() bool {
	return f.quotaReset != nil || f.snoozeDelay > 0
}

func classifySendFailure(sendErr error, now, deadline time.Time) sendFailure {
	if errors.Is(sendErr, mail.ErrPermanent) {
		return sendFailure{
			code:          mail.ErrPermanent,
			lastErrorCode: mail.ErrPermanent.Error(),
			permanent:     true,
		}
	}
	if errors.Is(sendErr, mail.ErrInProgress) {
		return sendFailure{
			code:          mail.ErrRetryable,
			lastErrorCode: mail.ErrInProgress.Error(),
			snoozeDelay:   inProgressDelay,
		}
	}
	code := safeReason(sendErr, mail.ErrRetryable)
	failure := sendFailure{
		code:          code,
		lastErrorCode: code.Error(),
	}
	limit, _ := errors.AsType[*mail.RateLimitError](sendErr)
	if limit == nil {
		return failure
	}
	switch {
	case !limit.QuotaResetAt.IsZero():
		failure.quotaReset = limit
		failure.fallbackRetry = resetWake(now, deadline, limit)
	case limit.RetryAfter > 0:
		remaining := max(0, deadline.Sub(now))
		failure.fallbackRetry = now.Add(min(limit.RetryAfter, remaining))
		if limit.Kind == mail.RequestRate {
			failure.snoozeDelay = limit.RetryAfter
		}
	}
	return failure
}

func (w *Worker) handleSendError(ctx context.Context, job *river.Job[mailenqueue.Args], row *readyDelivery, sendErr error) error {
	if ctxerr.Canceled(ctx, sendErr) {
		return context.Canceled
	}
	persistCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), persistTimeout)
	defer cancel()

	failure := classifySendFailure(sendErr, time.Now(), row.deadline())
	job.Args.RetryAt = failure.fallbackRetry

	attempt, err := w.recordSendFailure(persistCtx, job, failure)
	if err != nil {
		if errors.Is(err, jobs.ErrAttempt) {
			job.Args.RetryAt = time.Time{}
		}
		return err
	}
	switch {
	case attempt.status == mailstate.Failed:
		return river.JobCancel(mail.ErrPermanent)
	case attempt.status != mailstate.Pending:
		return nil
	case failure.shouldSnooze():
		return river.JobSnooze(row.retryDelay(attempt, failure))
	default:
		return failure.code
	}
}

type sendAttempt struct {
	status mailstate.Status
	count  int64
	sendBy time.Time
	dbNow  time.Time
}

func (w *Worker) recordSendFailure(ctx context.Context, job *river.Job[mailenqueue.Args], failure sendFailure) (sendAttempt, error) {
	var attempt sendAttempt
	err := postgres.Transact(ctx, w.Pool, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx, `UPDATE app.mail_deliveries SET
			attempt_count=attempt_count+1, river_job_id=$2,
			last_error_code=CASE WHEN status='pending' THEN $3 ELSE last_error_code END,
			status=CASE WHEN status='pending' AND $4 THEN 'failed' ELSE status END,
			finalized_at=CASE WHEN status='pending' AND $4 THEN now() ELSE finalized_at END
			WHERE delivery_id=$1
			RETURNING status, attempt_count, send_by, clock_timestamp()`,
			job.Args.DeliveryID, job.ID, failure.lastErrorCode, failure.permanent).
			Scan(&attempt.status, &attempt.count, &attempt.sendBy, &attempt.dbNow)
		if err != nil {
			return err
		}
		return jobs.LockAttempt(ctx, tx, job.JobRow, rivertype.JobStateRunning)
	})
	return attempt, err
}

func (r readyDelivery) retryDelay(attempt sendAttempt, failure sendFailure) time.Duration {
	now := time.Now()
	remaining := min(r.dbSendBy.Sub(attempt.dbNow), attempt.sendBy.Sub(attempt.dbNow))
	if limit := r.prepared.sourceSendDeadline; !limit.IsZero() {
		remaining = min(remaining, limit.Sub(now))
	}
	if failure.quotaReset != nil {
		return max(0, resetWake(now, now.Add(remaining), failure.quotaReset).Sub(now))
	}
	shift := min(max(attempt.count-1, 0), maxRetryBackoffShift)
	backoff := time.Second << shift
	return max(0, min(max(failure.snoozeDelay, backoff), remaining))
}

func resetWake(now, deadline time.Time, limit *mail.RateLimitError) time.Time {
	wake := now.Add(max(minQuotaResetDelay, limit.RetryAfter, limit.QuotaResetAt.Sub(now)))
	if !wake.Before(deadline) {
		return deadline
	}
	window := min(maxQuotaJitterWindow, deadline.Sub(wake)/2)
	return wake.Add(window - rand.N(window/2+1)) //nolint:gosec // G404: non-security retry jitter
}

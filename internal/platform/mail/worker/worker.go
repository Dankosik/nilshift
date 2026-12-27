package mailworker

import (
	"cmp"
	"context"
	"errors"
	"math/rand/v2"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
	"example.com/backend/internal/platform/mail/internal/reason"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/strict"
)

const (
	DefaultPrepareTimeout    = 1500 * time.Millisecond
	MaxPrepareTimeout        = 3 * time.Second
	persistTimeout           = 1500 * time.Millisecond
	inProgressDelay          = 30 * time.Second
	MaxPrepareAndSendTimeout = jobs.DefaultJobTimeout - persistTimeout
	expiredReason            = "expired"
	DefaultSoftStop          = 6 * time.Second
	DefaultDrain             = 8 * time.Second
)

type Sender interface {
	Send(ctx context.Context, msg mail.Message) (mail.Receipt, error)
}

func CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	return jobs.CheckAccessFor(ctx, pool, "mail_delivery", `SELECT has_table_privilege('app.mail_deliveries', 'SELECT')
		AND (SELECT bool_and(has_column_privilege('app.mail_deliveries', col, 'UPDATE'))
			FROM unnest(ARRAY['status','provider_name','provider_message_id',
				'attempt_count','last_error_code','river_job_id','finalized_at']) AS col)`)
}

func ValidateTimeouts(prepare, send time.Duration) error {
	if prepare < 0 || prepare > MaxPrepareTimeout || send < 0 || send > mail.MaxSendTimeout ||
		cmp.Or(prepare, DefaultPrepareTimeout)+cmp.Or(send, mail.DefaultSendTimeout) > MaxPrepareAndSendTimeout {
		return jobs.ErrRegistry
	}
	return nil
}

type Source struct {
	prepareTx     func(context.Context, pgx.Tx, Delivery) (Prepared, error)
	prepareRemote func(context.Context, Delivery) (Prepared, error)
}

func TxSource(prepare func(context.Context, pgx.Tx, Delivery) (Prepared, error)) Source {
	return Source{prepareTx: prepare}
}

func RemoteSource(prepare func(context.Context, Delivery) (Prepared, error)) Source {
	return Source{prepareRemote: prepare}
}

type Worker struct {
	river.WorkerDefaults[mailenqueue.Args]
	Pool           *pgxpool.Pool
	Sender         Sender
	Source         Source
	RecordSentTx   func(ctx context.Context, tx pgx.Tx, deliveryID string, jobID int64, receipt mail.Receipt) error
	PrepareTimeout time.Duration
	SendTimeout    time.Duration
	MaxDeliveryAge time.Duration
}

func (w *Worker) ValidateWorker() error {
	if w == nil || w.Pool == nil || w.Sender == nil || w.MaxDeliveryAge < 0 || (w.Source.prepareTx == nil && w.Source.prepareRemote == nil) {
		return jobs.ErrRegistry
	}
	return ValidateTimeouts(w.PrepareTimeout, w.SendTimeout)
}

func (w *Worker) Work(ctx context.Context, job *river.Job[mailenqueue.Args]) error {
	if w.ValidateWorker() != nil {
		return jobs.ErrRegistry
	}
	job.Args.RetryAt = time.Time{}
	if !strict.ValidUUID(job.Args.DeliveryID) {
		return river.JobCancel(mail.ErrPermanent)
	}
	ready, err := w.prepareOrFinishAttempt(ctx, job)
	if err != nil || ready == nil {
		return err
	}
	delivery := ready.delivery
	msg, err := ready.prepared.Message(delivery)
	if err != nil {
		return w.finishPreparation(ctx, job, Prepared{kind: preparedRenderFailed})
	}
	if w.MaxDeliveryAge > 0 {
		ready.prepared = ready.prepared.LimitSendDeadline(ready.localSendBy)
	}
	deadline, ok := ready.deadlineForSend(time.Now(), w.SendTimeout)
	if !ok {
		return w.finishPreparation(ctx, job, Cancel(expiredReason))
	}
	sendCtx, cancel := context.WithDeadline(ctx, deadline)
	receipt, sendErr := w.Sender.Send(sendCtx, msg)
	cancel()
	if sendErr == nil {
		if receipt.Valid() {
			return w.markSent(ctx, job, delivery.ID, receipt)
		}
		sendErr = mail.ErrRetryable
	}
	return w.handleSendError(ctx, job, ready.deliveryRow, sendErr)
}

func (*Worker) NextRetry(job *river.Job[mailenqueue.Args]) time.Time {
	if !job.Args.RetryAt.After(time.Now()) {
		return time.Time{}
	}
	return job.Args.RetryAt
}

type deliveryRow struct {
	status      string
	delivery    Delivery
	dbSendBy    time.Time
	localSendBy time.Time
}

func (row deliveryRow) expiredAt(now time.Time) bool {
	return !now.Before(row.localSendBy)
}

type readyDelivery struct {
	deliveryRow
	prepared Prepared
}

func (r readyDelivery) deadlineForSend(now time.Time, timeout time.Duration) (time.Time, bool) {
	if r.expiredAt(now) {
		return time.Time{}, false
	}
	timeout = cmp.Or(timeout, mail.DefaultSendTimeout)
	sourceSendDeadline := r.prepared.sourceSendDeadline
	if sourceSendDeadline.IsZero() {
		return now.Add(timeout), true
	}
	if !now.Before(sourceSendDeadline) {
		return time.Time{}, false
	}
	return now.Add(min(timeout, sourceSendDeadline.Sub(now), r.localSendBy.Sub(now))), true
}

func (w *Worker) prepareOrFinishAttempt(ctx context.Context, job *river.Job[mailenqueue.Args]) (*readyDelivery, error) {
	if w.Source.prepareTx != nil {
		return w.prepareWithTx(ctx, job)
	}
	return w.prepareRemote(ctx, job)
}

func (w *Worker) prepareWithTx(ctx context.Context, job *river.Job[mailenqueue.Args]) (*readyDelivery, error) {
	var ready *readyDelivery
	var jobErr error
	err := postgres.Transact(ctx, w.Pool, func(tx pgx.Tx) error {
		row, err := w.loadDelivery(ctx, tx, job.Args.DeliveryID, true)
		if errors.Is(err, pgx.ErrNoRows) {
			jobErr = river.JobCancel(mail.ErrPermanent)
			return nil
		}
		if err != nil {
			return err
		}
		if !row.canPrepare() {
			return row.finishTx(ctx, tx, job)
		}
		prepCtx, cancel := context.WithTimeout(ctx, cmp.Or(w.PrepareTimeout, DefaultPrepareTimeout))
		prep, err := resolvePrepared(w.Source.prepareTx(prepCtx, tx, row.delivery))
		cancel()
		if err != nil {
			return err
		}
		if prep.IsReady() {
			ready = &readyDelivery{deliveryRow: row, prepared: prep}
			return nil
		}
		var txErr error
		jobErr, txErr = finishPreparationTx(ctx, tx, job, prep)
		return txErr
	})
	if err != nil {
		return nil, err
	}
	return ready, jobErr
}

func (row deliveryRow) canPrepare() bool {
	return row.status == "pending" && !row.expiredAt(time.Now())
}

func (row deliveryRow) finishTx(ctx context.Context, tx pgx.Tx, job *river.Job[mailenqueue.Args]) error {
	if row.status == "pending" {
		return cancelTx(ctx, tx, job, row.delivery.ID, expiredReason)
	}
	_, err := river.JobCompleteTx[*riverpgxv5.Driver](ctx, tx, job)
	return err
}

func (w *Worker) prepareRemote(ctx context.Context, job *river.Job[mailenqueue.Args]) (*readyDelivery, error) {
	var row deliveryRow
	err := w.Pool.AcquireFunc(ctx, func(conn *pgxpool.Conn) error {
		var err error
		row, err = w.loadDelivery(ctx, conn, job.Args.DeliveryID, false)
		return err
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, river.JobCancel(mail.ErrPermanent)
	}
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !row.canPrepare() {
		return nil, postgres.Transact(ctx, w.Pool, func(tx pgx.Tx) error {
			return row.finishTx(ctx, tx, job)
		})
	}
	prepCtx, cancel := context.WithTimeout(ctx, cmp.Or(w.PrepareTimeout, DefaultPrepareTimeout))
	prep, prepErr := w.Source.prepareRemote(prepCtx, row.delivery)
	cancel()
	if ctx.Err() == context.Canceled && errors.Is(prepErr, context.Canceled) {
		return nil, context.Canceled
	}
	prep, err = resolvePrepared(prep, prepErr)
	if err != nil {
		prep = Retry(safeReason(err, ErrSourceUnavailable))
	}
	if prep.IsReady() {
		return &readyDelivery{deliveryRow: row, prepared: prep}, nil
	}
	return nil, w.finishPreparation(ctx, job, prep)
}

func (w *Worker) finishPreparation(ctx context.Context, job *river.Job[mailenqueue.Args], prep Prepared) error {
	var jobErr error
	err := postgres.Transact(ctx, w.Pool, func(tx pgx.Tx) error {
		var txErr error
		jobErr, txErr = finishPreparationTx(ctx, tx, job, prep)
		return txErr
	})
	if err != nil {
		return err
	}
	return jobErr
}

func finishPreparationTx(ctx context.Context, tx pgx.Tx, job *river.Job[mailenqueue.Args], prep Prepared) (jobErr, txErr error) {
	id := job.Args.DeliveryID
	switch prep.kind {
	case preparedCancel:
		return nil, cancelTx(ctx, tx, job, id, prep.cancelReason)
	case preparedRenderFailed:
		return river.JobCancel(ErrRenderFailed), failTx(ctx, tx, id, job.ID, ErrRenderFailed)
	case preparedRetry:
		code := safeReason(prep.retryErr, mail.ErrRetryable)
		return code, recordAttemptTx(ctx, tx, id, job.ID, code)
	default:
		return nil, jobs.ErrRegistry
	}
}

func (w *Worker) markSent(ctx context.Context, job *river.Job[mailenqueue.Args], deliveryID string, r mail.Receipt) error {
	persistCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), persistTimeout)
	defer cancel()
	return postgres.Transact(persistCtx, w.Pool, func(tx pgx.Tx) error {
		record := w.RecordSentTx
		if record == nil {
			record = recordSentTx
		}
		if err := record(persistCtx, tx, deliveryID, job.ID, r); err != nil {
			return err
		}
		_, err := river.JobCompleteTx[*riverpgxv5.Driver](persistCtx, tx, job)
		return err
	})
}

func recordSentTx(ctx context.Context, tx pgx.Tx, deliveryID string, jobID int64, r mail.Receipt) error {
	_, err := tx.Exec(ctx, `UPDATE app.mail_deliveries
		SET status = 'sent', provider_name = $2, provider_message_id = $3,
			attempt_count = attempt_count + 1, last_error_code = NULL,
			river_job_id = $4, finalized_at = now()
		WHERE delivery_id = $1 AND status = 'pending'`,
		deliveryID, r.Provider, r.MessageID, jobID)
	return err
}

func (w *Worker) handleSendError(ctx context.Context, job *river.Job[mailenqueue.Args], row deliveryRow, sendErr error) error {
	deliveryID, jobID := row.delivery.ID, job.ID
	if ctx.Err() == context.Canceled && errors.Is(sendErr, context.Canceled) {
		return context.Canceled
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), persistTimeout)
	defer cancel()
	if errors.Is(sendErr, mail.ErrPermanent) {
		if err := postgres.Transact(ctx, w.Pool, func(tx pgx.Tx) error { return failTx(ctx, tx, deliveryID, jobID, mail.ErrPermanent) }); err != nil {
			return err
		}
		return river.JobCancel(mail.ErrPermanent)
	}
	if errors.Is(sendErr, mail.ErrInProgress) {
		return w.deferSubmission(ctx, job, inProgressDelay, nil)
	}
	if limit, ok := errors.AsType[*mail.RateLimitError](sendErr); ok && limit != nil {
		now := time.Now()
		remaining := max(0, row.dbSendBy.Sub(now))
		switch {
		case !limit.QuotaResetAt.IsZero():
			job.Args.RetryAt = resetWake(now, row.dbSendBy, limit)
			return w.deferSubmission(ctx, job, 0, limit)
		case limit.RetryAfter > 0:
			job.Args.RetryAt = now.Add(min(limit.RetryAfter, remaining))
			if limit.Kind == mail.RequestRate {
				return w.deferSubmission(ctx, job, limit.RetryAfter, nil)
			}
		}
	}
	code := safeReason(sendErr, mail.ErrRetryable)
	if err := postgres.Transact(ctx, w.Pool, func(tx pgx.Tx) error { return recordAttemptTx(ctx, tx, deliveryID, jobID, code) }); err != nil {
		return err
	}
	return code
}

func resetWake(now, deadline time.Time, limit *mail.RateLimitError) time.Time {
	wake := now.Add(max(time.Second, limit.RetryAfter, limit.QuotaResetAt.Sub(now)))
	if !wake.Before(deadline) {
		return deadline
	}
	window := min(30*time.Second, deadline.Sub(wake)/2)
	return wake.Add(window - rand.N(window/2+1)) //nolint:gosec // G404: non-security retry jitter
}

func (w *Worker) deferSubmission(ctx context.Context, job *river.Job[mailenqueue.Args], delay time.Duration, reset *mail.RateLimitError) error {
	var code *string
	if reset != nil {
		code = new(reset.JobReason())
	}
	var attempts int64
	var created, deadline, now time.Time
	err := postgres.Transact(ctx, w.Pool, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, `UPDATE app.mail_deliveries
			SET attempt_count = attempt_count + 1, last_error_code = $3, river_job_id = $2
			WHERE delivery_id = $1 AND status = 'pending'
			RETURNING attempt_count, created_at, send_by, clock_timestamp()`, job.Args.DeliveryID, job.ID, code).Scan(&attempts, &created, &deadline, &now)
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	deadline = w.sendBy(created, deadline)
	if reset != nil {
		return river.JobSnooze(max(0, time.Until(resetWake(now, deadline, reset))))
	}
	delay = max(delay, time.Second<<min(attempts-1, 4))
	return river.JobSnooze(max(0, min(delay, deadline.Sub(now))))
}

type rowQuerier interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

func (w *Worker) sendBy(created, deadline time.Time) time.Time {
	if w.MaxDeliveryAge > 0 && created.Add(w.MaxDeliveryAge).Before(deadline) {
		return created.Add(w.MaxDeliveryAge)
	}
	return deadline
}

func (w *Worker) loadDelivery(ctx context.Context, db rowQuerier, id string, lock bool) (deliveryRow, error) {
	const read = `SELECT delivery_key, source_kind, source_id, template_name, template_version,
		created_at, send_by, status, statement_timestamp()
		FROM app.mail_deliveries WHERE delivery_id = $1`
	query := read
	if lock {
		query = read + ` FOR UPDATE`
	}
	delivery := Delivery{ID: id}
	var status string
	var created, dbSendBy, dbStatementStart time.Time
	queryStart := time.Now()
	err := db.QueryRow(ctx, query, id).Scan(
		&delivery.DeliveryKey, &delivery.SourceKind, &delivery.SourceID, &delivery.TemplateName, &delivery.TemplateVersion,
		&created, &dbSendBy, &status, &dbStatementStart,
	)
	if err != nil {
		return deliveryRow{}, err
	}
	dbSendBy = w.sendBy(created, dbSendBy)
	return deliveryRow{
		delivery: delivery, status: status, dbSendBy: dbSendBy,
		localSendBy: queryStart.Add(dbSendBy.Sub(dbStatementStart)),
	}, nil
}

func cancelTx(ctx context.Context, tx pgx.Tx, job *river.Job[mailenqueue.Args], deliveryID, reason string) error {
	if !strict.CleanBounded(reason, 64) {
		reason = ""
	}
	if _, err := tx.Exec(ctx, `UPDATE app.mail_deliveries
		SET status = 'cancelled', last_error_code = NULLIF($2, ''), river_job_id = $3, finalized_at = now()
		WHERE delivery_id = $1 AND status = 'pending'`,
		deliveryID, reason, job.ID); err != nil {
		return err
	}
	_, err := river.JobCompleteTx[*riverpgxv5.Driver](ctx, tx, job)
	return err
}

func failTx(ctx context.Context, tx pgx.Tx, deliveryID string, jobID int64, code reason.Error) error {
	_, err := tx.Exec(ctx, `UPDATE app.mail_deliveries
		SET status = 'failed', attempt_count = attempt_count + 1,
			last_error_code = $2, river_job_id = $3, finalized_at = now()
		WHERE delivery_id = $1 AND status = 'pending'`,
		deliveryID, code.Error(), jobID)
	return err
}

func recordAttemptTx(ctx context.Context, tx pgx.Tx, deliveryID string, jobID int64, code reason.Error) error {
	_, err := tx.Exec(ctx, `UPDATE app.mail_deliveries
		SET attempt_count = attempt_count + 1, last_error_code = $2, river_job_id = $3
		WHERE delivery_id = $1 AND status = 'pending'`,
		deliveryID, code.Error(), jobID)
	return err
}

func safeReason(err error, fallback reason.Error) reason.Error {
	if r, ok := errors.AsType[reason.Error](err); ok && r.Error() != "" {
		return r
	}
	if errors.Is(err, mail.ErrRateLimited) {
		return mail.ErrRateLimited
	}
	return fallback
}

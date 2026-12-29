package mailworker

import (
	"cmp"
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivertype"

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
	MaxPrepareAndSendTimeout = jobs.DefaultJobTimeout - persistTimeout
	expiredReason            = "expired"
)

type Sender interface {
	Send(ctx context.Context, msg mail.Message) (mail.Receipt, error)
}

const readDelivery = `SELECT delivery_key, source_kind, source_id, template_name, template_version,
	created_at, send_by, status, statement_timestamp()
	FROM app.mail_deliveries WHERE delivery_id = $1`

func CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	return jobs.CheckAccessFor(ctx, pool, "mail_delivery", `SELECT has_table_privilege('app.mail_deliveries', 'SELECT')
		AND NOT EXISTS (`+readDelivery+` LIMIT 0)
		AND (SELECT bool_and(has_column_privilege('app.mail_deliveries', col, 'UPDATE'))
			FROM unnest(ARRAY['status','provider_name','provider_message_id',
				'attempt_count','last_error_code','river_job_id','finalized_at']) AS col)`, nil)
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
	msg, err := ready.prepared.Message(ready.delivery)
	if err != nil {
		return w.finishPreparation(ctx, job, Prepared{kind: preparedRenderFailed})
	}
	deadline, ok := ready.deadlineForSend(time.Now(), w.SendTimeout)
	if !ok {
		return w.finishPreparation(ctx, job, Cancel(expiredReason))
	}
	sendCtx, cancel := context.WithDeadline(ctx, deadline)
	receipt, sendErr := w.Sender.Send(sendCtx, msg)
	cancel()
	if sendErr != nil {
		return w.handleSendError(ctx, job, ready, sendErr)
	}
	if !receipt.Valid() {
		return w.handleSendError(ctx, job, ready, mail.ErrRetryable)
	}
	return w.markSent(ctx, job, receipt)
}

type deliveryRow struct {
	status      string
	delivery    Delivery
	dbSendBy    time.Time
	localSendBy time.Time
}

func (row deliveryRow) canPrepare(now time.Time) bool {
	return row.status == "pending" && now.Before(row.localSendBy)
}

type readyDelivery struct {
	deliveryRow
	prepared Prepared
}

func (r readyDelivery) deadline() time.Time {
	if limit := r.prepared.sourceSendDeadline; !limit.IsZero() && limit.Before(r.localSendBy) {
		return limit
	}
	return r.localSendBy
}

func (r readyDelivery) deadlineForSend(now time.Time, timeout time.Duration) (time.Time, bool) {
	remaining := min(cmp.Or(timeout, mail.DefaultSendTimeout), r.deadline().Sub(now))
	if remaining <= 0 {
		return time.Time{}, false
	}
	return now.Add(remaining), true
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
		if !row.canPrepare(time.Now()) {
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

func (row deliveryRow) finishTx(ctx context.Context, tx pgx.Tx, job *river.Job[mailenqueue.Args]) error {
	if row.status == "pending" {
		return cancelTx(ctx, tx, job, expiredReason)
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
	if !row.canPrepare(time.Now()) {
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
	switch prep.kind {
	case preparedCancel:
		return nil, cancelTx(ctx, tx, job, prep.cancelReason)
	case preparedRenderFailed:
		return river.JobCancel(ErrRenderFailed), failTx(ctx, tx, job, ErrRenderFailed)
	case preparedRetry:
		code := safeReason(prep.retryErr, mail.ErrRetryable)
		return code, recordAttemptTx(ctx, tx, job, code)
	default:
		return nil, jobs.ErrRegistry
	}
}

func (w *Worker) markSent(ctx context.Context, job *river.Job[mailenqueue.Args], r mail.Receipt) error {
	persistCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), persistTimeout)
	defer cancel()
	return postgres.Transact(persistCtx, w.Pool, func(tx pgx.Tx) error {
		record := w.RecordSentTx
		if record == nil {
			record = recordSentTx
		}
		if err := record(persistCtx, tx, job.Args.DeliveryID, job.ID, r); err != nil {
			return err
		}
		_, err := river.JobCompleteTx[*riverpgxv5.Driver](persistCtx, tx, job)
		return err
	})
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
	query := readDelivery
	if lock {
		query += ` FOR UPDATE`
	}
	delivery := Delivery{ID: id}
	var status string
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
		delivery: delivery, status: status, dbSendBy: dbSendBy,
		localSendBy: queryStart.Add(dbSendBy.Sub(dbStatementStart)),
	}, nil
}

func cancelTx(ctx context.Context, tx pgx.Tx, job *river.Job[mailenqueue.Args], reason string) error {
	if !strict.CleanBounded(reason, 64) {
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
	_, err := river.JobCompleteTx[*riverpgxv5.Driver](ctx, tx, job)
	return err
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

func safeReason(err error, fallback reason.Error) reason.Error {
	if r, ok := errors.AsType[reason.Error](err); ok && r.Error() != "" {
		return r
	}
	if errors.Is(err, mail.ErrRateLimited) {
		return mail.ErrRateLimited
	}
	return fallback
}

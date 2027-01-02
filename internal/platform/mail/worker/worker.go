// Package mailworker executes River mail_send_v1 jobs with transactional or
// remote content preparation, bounded send deadlines, rate-limit and quota
// snoozing, and detached persistence of delivery outcomes.
package mailworker

import (
	"cmp"
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/mail"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
	"example.com/backend/internal/platform/mail/internal/reason"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/ctxerr"
	"example.com/backend/internal/platform/service/strict"
)

const (
	// DefaultPrepareTimeout is the default timeout for Source preparation when Worker.PrepareTimeout is zero.
	DefaultPrepareTimeout = 1500 * time.Millisecond
	// MaxPrepareTimeout caps Worker.PrepareTimeout.
	MaxPrepareTimeout = 3 * time.Second
	persistTimeout    = 1500 * time.Millisecond
	// MaxPrepareAndSendTimeout caps the sum of PrepareTimeout and SendTimeout to preserve persistTimeout within jobs.DefaultJobTimeout.
	MaxPrepareAndSendTimeout = jobs.DefaultJobTimeout - persistTimeout
	expiredReason            = "expired"
)

// Sender transmits a rendered outbound mail.Message to a provider and returns
// its acceptance Receipt.
type Sender interface {
	Send(ctx context.Context, msg mail.Message) (mail.Receipt, error)
}

// ValidateTimeouts checks that prepare and send are non-negative, within their
// respective maxima, and leave at least persistTimeout inside
// jobs.DefaultJobTimeout. Zero values represent defaults.
func ValidateTimeouts(prepare, send time.Duration) error {
	if prepare < 0 || prepare > MaxPrepareTimeout || send < 0 || send > mail.MaxSendTimeout ||
		cmp.Or(prepare, DefaultPrepareTimeout)+cmp.Or(send, mail.DefaultSendTimeout) > MaxPrepareAndSendTimeout {
		return jobs.ErrRegistry
	}
	return nil
}

// Source prepares email content for a pending Delivery, either inside a
// PostgreSQL transaction (TxSource) or out-of-band over RPC (RemoteSource).
type Source struct {
	prepareTx     func(context.Context, pgx.Tx, Delivery) (Prepared, error)
	prepareRemote func(context.Context, Delivery) (Prepared, error)
}

// TxSource wraps a preparation callback executed inside the worker's FOR UPDATE
// transaction on app.mail_deliveries.
func TxSource(prepare func(context.Context, pgx.Tx, Delivery) (Prepared, error)) Source {
	return Source{prepareTx: prepare}
}

// RemoteSource wraps a preparation callback executed outside any PostgreSQL
// transaction, such as a remote mTLS gRPC call.
func RemoteSource(prepare func(context.Context, Delivery) (Prepared, error)) Source {
	return Source{prepareRemote: prepare}
}

// Worker processes mailenqueue.Args River jobs, coordinating preparation,
// deadline enforcement, provider sending, retry/snooze scheduling, and atomic
// completion in app.mail_deliveries.
type Worker struct {
	river.WorkerDefaults[mailenqueue.Args]
	Pool   *pgxpool.Pool
	Sender Sender
	Source Source
	// RecordSentTx optionally overrides how provider acceptance is recorded inside the completion transaction.
	RecordSentTx func(ctx context.Context, tx pgx.Tx, deliveryID string, jobID int64, receipt mail.Receipt) error
	// PrepareTimeout bounds Source preparation; zero defaults to DefaultPrepareTimeout.
	PrepareTimeout time.Duration
	// SendTimeout bounds Sender.Send; zero defaults to mail.DefaultSendTimeout.
	SendTimeout time.Duration
	// MaxDeliveryAge optionally tightens send_by to created_at + MaxDeliveryAge (e.g. provider idempotency window).
	MaxDeliveryAge time.Duration
}

// ValidateWorker checks that Pool, Sender, Source, MaxDeliveryAge, and timeouts
// are valid.
func (w *Worker) ValidateWorker() error {
	if w == nil || w.Pool == nil || w.Sender == nil || w.MaxDeliveryAge < 0 || (w.Source.prepareTx == nil && w.Source.prepareRemote == nil) {
		return jobs.ErrRegistry
	}
	return ValidateTimeouts(w.PrepareTimeout, w.SendTimeout)
}

// Work executes one mail delivery job: validates the UUID, prepares content
// before the effective deadline, invokes Sender.Send, and persists sent,
// cancelled, failed, or retryable outcomes detached from shutdown cancellation.
func (w *Worker) Work(ctx context.Context, job *river.Job[mailenqueue.Args]) error {
	if err := w.ValidateWorker(); err != nil {
		return err
	}
	job.Args.RetryAt = time.Time{}
	if !strict.ValidUUID(job.Args.DeliveryID) {
		return river.JobCancel(mail.ErrPermanent)
	}
	ready, err := w.prepare(ctx, job)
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

func (w *Worker) prepare(ctx context.Context, job *river.Job[mailenqueue.Args]) (*readyDelivery, error) {
	if w.Source.prepareTx != nil {
		return w.prepareWithTx(ctx, job)
	}
	return w.prepareRemote(ctx, job)
}

func (w *Worker) prepareWithTx(ctx context.Context, job *river.Job[mailenqueue.Args]) (*readyDelivery, error) {
	var ready *readyDelivery
	var jobErr error
	err := postgres.Transact(ctx, w.Pool, func(tx pgx.Tx) error {
		row, err := w.loadDelivery(ctx, tx, readDelivery+" FOR UPDATE", job.Args.DeliveryID)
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

func (w *Worker) prepareRemote(ctx context.Context, job *river.Job[mailenqueue.Args]) (*readyDelivery, error) {
	var row deliveryRow
	err := w.Pool.AcquireFunc(ctx, func(conn *pgxpool.Conn) error {
		var err error
		row, err = w.loadDelivery(ctx, conn, readDelivery, job.Args.DeliveryID)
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
	if ctxerr.Canceled(ctx, prepErr) {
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
	if prep.kind == preparedRetry || prep.kind == preparedRenderFailed {
		var stop context.CancelFunc
		ctx, stop = context.WithTimeout(context.WithoutCancel(ctx), persistTimeout)
		defer stop()
	}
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
		if err := jobs.LockAttempt(persistCtx, tx, job.JobRow, rivertype.JobStateRunning); err != nil {
			if errors.Is(err, jobs.ErrAttempt) {
				return nil
			}
			return err
		}
		return enqueue.CompleteTx(persistCtx, tx, job)
	})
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
